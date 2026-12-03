use super::utils::test_listing;
use crate::event_processor::utils::default_moderation_tests;
use crate::event_processor::utils::watcher::{
    retrieve_and_handle_event_line, HomeserverHashIdPath, WatcherTest,
};
use anyhow::Result;
use chrono::Utc;
use nexus_common::db::kv::SortOrder;
use nexus_common::db::{fetch_all_rows_from_graph, queries};
use nexus_common::models::event::{EventProcessorError, EventType};
use nexus_common::models::marketplace::{
    ListingDetails, ListingStream, ListingStreamFilters, ListingStreamSorting, ModeratedListing,
};
use nexus_common::models::tag::listing::TagListing;
use nexus_common::models::tag::traits::TagCollection;
use nexus_common::types::Pagination;
use nexus_watcher::events::handlers::listing::release_moderation;
use nexus_watcher::events::retry::event::RetryEvent;
use pubky::{recovery_file, Keypair};
use pubky_app_specs::{
    listing_uri_builder,
    traits::{HasIdPath, HashId, TimestampId},
    user_uri_builder, PubkyAppListing, PubkyAppListingCondition, PubkyAppTag, PubkyAppUser,
    PubkyId,
};
use std::sync::Arc;
use tokio::fs;

/// The label `default_moderation_tests` moderates on behalf of the test moderator.
pub(super) const MODERATED_LABEL: &str = "label_to_moderate";

pub(super) fn seller_profile(name: &str) -> PubkyAppUser {
    PubkyAppUser {
        bio: None,
        image: None,
        links: None,
        name: name.to_string(),
        status: None,
    }
}

pub(super) async fn moderator_keypair() -> Keypair {
    let recovery = fs::read("./tests/event_processor/utils/moderator_key.pkarr")
        .await
        .unwrap();
    recovery_file::decrypt_recovery_file(&recovery, "password").unwrap()
}

pub(super) fn tag_on_listing(owner_id: &str, listing_id: &str, label: &str) -> PubkyAppTag {
    PubkyAppTag {
        uri: listing_uri_builder(owner_id.to_string(), listing_id.to_string()),
        label: label.to_string(),
        created_at: Utc::now().timestamp_millis(),
    }
}

pub(super) fn tag_event_uri(tagger_id: &str, tag: &PubkyAppTag) -> String {
    format!(
        "pubky://{tagger_id}{}",
        PubkyAppTag::create_path(&tag.create_id())
    )
}

fn seller_filters(seller_id: &str) -> ListingStreamFilters {
    ListingStreamFilters {
        seller_id: Some(seller_id.to_string()),
        ..Default::default()
    }
}

pub(super) async fn seller_stream_ids(seller_id: &str) -> Vec<String> {
    ListingStream::get_listings(
        seller_filters(seller_id),
        Pagination::default(),
        SortOrder::Descending,
        ListingStreamSorting::Timeline,
    )
    .await
    .unwrap()
    .map(|stream| stream.0.into_iter().map(|entry| entry.id.clone()).collect())
    .unwrap_or_default()
}

/// Asserts the listing is everywhere in the index: graph, details cache,
/// the per-seller stream and the detail read.
pub(super) async fn assert_listed(owner_id: &str, listing_id: &str) {
    assert!(ListingDetails::get_from_graph(owner_id, listing_id)
        .await
        .unwrap()
        .is_some());
    assert!(ListingDetails::get_from_index(owner_id, listing_id)
        .await
        .unwrap()
        .is_some());
    assert!(seller_stream_ids(owner_id)
        .await
        .contains(&listing_id.to_string()));
    assert!(ListingDetails::get_by_id(owner_id, listing_id)
        .await
        .unwrap()
        .is_some());
}

/// Asserts no part of the index serves the listing.
pub(super) async fn assert_hidden(owner_id: &str, listing_id: &str) {
    assert!(ListingDetails::get_from_graph(owner_id, listing_id)
        .await
        .unwrap()
        .is_none());
    assert!(ListingDetails::get_from_index(owner_id, listing_id)
        .await
        .unwrap()
        .is_none());
    assert!(!seller_stream_ids(owner_id)
        .await
        .contains(&listing_id.to_string()));
    assert!(ListingDetails::get_by_id(owner_id, listing_id)
        .await
        .unwrap()
        .is_none());
}

#[tokio_shared_rt::test(shared)]
async fn moderated_listing_is_hidden_and_restored_when_the_moderator_removes_the_tag() -> Result<()>
{
    let mut test = WatcherTest::setup().await?;
    let seller_kp = Keypair::random();
    let seller_id = test
        .create_user(&seller_kp, &seller_profile("Watcher:ModListing:Seller"))
        .await?;
    let moderator_kp = moderator_keypair().await;
    let moderator_id = test
        .create_user(
            &moderator_kp,
            &seller_profile("Watcher:ModListing:Moderator"),
        )
        .await?;

    let listing = test_listing(
        &seller_id,
        "Moderated boots",
        "fashion",
        PubkyAppListingCondition::New,
        12_000,
    );
    let (listing_id, listing_path) = test.create_listing(&seller_kp, &listing).await?;
    assert_listed(&seller_id, &listing_id).await;

    // A community tag on the listing goes away with it
    let community_tag = tag_on_listing(&seller_id, &listing_id, "handmade");
    test.put(&seller_kp, &community_tag.hs_path(), &community_tag)
        .await?;
    assert!(
        TagListing::get_by_id(&seller_id, Some(&listing_id), None, None, None, None, None)
            .await?
            .is_some_and(|tags| !tags.is_empty())
    );

    // The moderator tags the listing: it disappears from every read
    let moderation_tag = tag_on_listing(&seller_id, &listing_id, MODERATED_LABEL);
    let moderation_path = moderation_tag.hs_path();
    test.put(&moderator_kp, &moderation_path, &moderation_tag)
        .await?;

    assert_hidden(&seller_id, &listing_id).await;
    assert!(ModeratedListing::is_moderated(&seller_id, &listing_id).await?);
    assert!(
        TagListing::get_by_id(&seller_id, Some(&listing_id), None, None, None, None, None)
            .await?
            .is_none_or(|tags| tags.is_empty()),
        "community tags of a moderated listing are removed with it"
    );

    // The moderator's own tag is a marker, not a community tag
    let moderator_tag_rows = fetch_all_rows_from_graph(queries::get::moderated_listings_of_tag(
        &moderator_id,
        &moderation_tag.create_id(),
    ))
    .await?;
    assert_eq!(moderator_tag_rows.len(), 1);

    // A later edit by the seller does not bring it back
    let mut edited = listing.clone();
    edited.listing_id = listing_id.clone();
    edited.title = "Moderated boots v2".to_string();
    edited.revision = 2;
    edited.updated_at = "2025-01-02T00:00:00Z".to_string();
    test.put(&seller_kp, &listing_path, &edited).await?;
    assert_hidden(&seller_id, &listing_id).await;

    // The moderator removes the tag: the listing is back with the seller's latest record
    test.del(&moderator_kp, &moderation_path).await?;
    assert!(!ModeratedListing::is_moderated(&seller_id, &listing_id).await?);
    assert_listed(&seller_id, &listing_id).await;
    let restored = ListingDetails::get_by_id(&seller_id, &listing_id)
        .await?
        .expect("restored listing");
    assert_eq!(restored.title, "Moderated boots v2");
    assert_eq!(restored.revision, 2);

    test.del(&seller_kp, &listing_path).await?;
    assert_hidden(&seller_id, &listing_id).await;
    test.cleanup_user(&seller_kp).await?;
    Ok(())
}

#[tokio_shared_rt::test(shared)]
async fn moderation_tag_before_the_listing_keeps_it_hidden_without_a_seller_profile() -> Result<()>
{
    let mut test = WatcherTest::setup().await?;
    // The seller has an account but no profile.json, so no User node: an
    // unmoderated listing would wait in the retry queue for it.
    let seller_kp = Keypair::random();
    test.register_user(&seller_kp).await?;
    let seller_id = seller_kp.public_key().to_z32();
    let moderator_kp = moderator_keypair().await;
    test.create_user(
        &moderator_kp,
        &seller_profile("Watcher:ModBefore:Moderator"),
    )
    .await?;

    let mut listing = test_listing(
        &seller_id,
        "Tagged before published",
        "fashion",
        PubkyAppListingCondition::New,
        5_000,
    );
    listing.listing_id = listing.create_id();
    let listing_id = listing.listing_id.clone();
    let listing_path: pubky::ResourcePath = PubkyAppListing::create_path(&listing_id).parse()?;

    // The tag event comes first
    let moderation_tag = tag_on_listing(&seller_id, &listing_id, MODERATED_LABEL);
    test.put(&moderator_kp, &moderation_tag.hs_path(), &moderation_tag)
        .await?;
    assert!(ModeratedListing::is_moderated(&seller_id, &listing_id).await?);

    // Then the listing event: it is not indexed and does not wait for the seller
    test.put(&seller_kp, &listing_path, &listing).await?;
    assert_hidden(&seller_id, &listing_id).await;
    let retry_key = format!(
        "{}:{}",
        EventType::Put,
        RetryEvent::generate_index_key(&listing_uri_builder(seller_id.clone(), listing_id.clone()))
            .expect("listing retry key")
    );
    assert!(
        RetryEvent::check_uri(&retry_key).await?.is_none(),
        "a moderated listing must not wait in the retry queue for its seller"
    );

    // The seller's profile arriving later changes nothing
    test.create_profile(&seller_kp, &seller_profile("Watcher:ModBefore:Seller"))
        .await?;
    assert_hidden(&seller_id, &listing_id).await;

    test.del(&moderator_kp, &moderation_tag.hs_path()).await?;
    test.del(&seller_kp, &listing_path).await?;
    Ok(())
}

#[tokio_shared_rt::test(shared)]
async fn replaying_the_tag_and_the_listing_in_either_order_keeps_the_listing_hidden() -> Result<()>
{
    let mut test = WatcherTest::setup().await?;
    let seller_kp = Keypair::random();
    let seller_id = test
        .create_user(&seller_kp, &seller_profile("Watcher:ModReplay:Seller"))
        .await?;
    let moderator_kp = moderator_keypair().await;
    let moderator_id = test
        .create_user(
            &moderator_kp,
            &seller_profile("Watcher:ModReplay:Moderator"),
        )
        .await?;

    let listing = test_listing(
        &seller_id,
        "Replayed boots",
        "fashion",
        PubkyAppListingCondition::New,
        7_000,
    );
    let (listing_id, listing_path) = test.create_listing(&seller_kp, &listing).await?;
    let moderation_tag = tag_on_listing(&seller_id, &listing_id, MODERATED_LABEL);
    test.put(&moderator_kp, &moderation_tag.hs_path(), &moderation_tag)
        .await?;
    assert_hidden(&seller_id, &listing_id).await;

    let tag_put = format!("PUT {}", tag_event_uri(&moderator_id, &moderation_tag));
    let listing_put = format!(
        "PUT {}",
        listing_uri_builder(seller_id.clone(), listing_id.clone())
    );
    let moderation = Arc::new(default_moderation_tests());
    let tag_id = moderation_tag.create_id();

    // A reindex starts from clean databases: wipe the listing's state and the marker
    for order in [[&tag_put, &listing_put], [&listing_put, &tag_put]] {
        ModeratedListing::delete(&moderator_id, &tag_id).await?;
        nexus_watcher::events::handlers::listing::del(
            PubkyId::try_from(seller_id.as_str()).map_err(anyhow::Error::msg)?,
            listing_id.clone(),
        )
        .await?;
        assert!(!ModeratedListing::is_moderated(&seller_id, &listing_id).await?);

        for line in order {
            retrieve_and_handle_event_line(line, moderation.clone()).await?;
        }
        assert_hidden(&seller_id, &listing_id).await;
        assert!(ModeratedListing::is_moderated(&seller_id, &listing_id).await?);
    }

    test.del(&moderator_kp, &moderation_tag.hs_path()).await?;
    assert_listed(&seller_id, &listing_id).await;
    test.del(&seller_kp, &listing_path).await?;
    Ok(())
}

#[tokio_shared_rt::test(shared)]
async fn tags_that_are_not_the_moderators_do_not_hide_a_listing() -> Result<()> {
    let mut test = WatcherTest::setup().await?;
    let seller_kp = Keypair::random();
    let seller_id = test
        .create_user(&seller_kp, &seller_profile("Watcher:ModNone:Seller"))
        .await?;
    let other_kp = Keypair::random();
    let other_id = test
        .create_user(&other_kp, &seller_profile("Watcher:ModNone:Other"))
        .await?;
    let moderator_kp = moderator_keypair().await;
    test.create_user(&moderator_kp, &seller_profile("Watcher:ModNone:Moderator"))
        .await?;

    let listing = test_listing(
        &seller_id,
        "Unmoderated boots",
        "fashion",
        PubkyAppListingCondition::New,
        9_000,
    );
    let (listing_id, listing_path) = test.create_listing(&seller_kp, &listing).await?;

    // Another user using the moderated label, and the seller tagging their own listing with it
    for tagger in [&other_kp, &seller_kp] {
        let tag = tag_on_listing(&seller_id, &listing_id, MODERATED_LABEL);
        test.put(tagger, &tag.hs_path(), &tag).await?;
    }
    assert!(!ModeratedListing::is_moderated(&seller_id, &listing_id).await?);
    assert_listed(&seller_id, &listing_id).await;
    let tags = TagListing::get_by_id(&seller_id, Some(&listing_id), None, None, None, None, None)
        .await?
        .expect("community tags are indexed");
    assert_eq!(tags[0].label, MODERATED_LABEL);
    assert_eq!(tags[0].taggers_count, 2);
    assert!(tags[0].taggers.contains(&other_id));

    // The moderator using a label outside the moderated set is a normal tag
    let unrelated = tag_on_listing(&seller_id, &listing_id, "nice-boots");
    test.put(&moderator_kp, &unrelated.hs_path(), &unrelated)
        .await?;
    assert!(!ModeratedListing::is_moderated(&seller_id, &listing_id).await?);
    assert_listed(&seller_id, &listing_id).await;

    test.del(&seller_kp, &listing_path).await?;
    Ok(())
}

#[tokio_shared_rt::test(shared)]
async fn listing_stays_hidden_until_every_moderation_tag_is_removed() -> Result<()> {
    let mut test = WatcherTest::setup().await?;
    let seller_kp = Keypair::random();
    let seller_id = test
        .create_user(&seller_kp, &seller_profile("Watcher:ModTwo:Seller"))
        .await?;
    let moderator_kp = moderator_keypair().await;
    let moderator_id = test
        .create_user(&moderator_kp, &seller_profile("Watcher:ModTwo:Moderator"))
        .await?;

    let listing = test_listing(
        &seller_id,
        "Doubly moderated boots",
        "fashion",
        PubkyAppListingCondition::New,
        3_000,
    );
    let (listing_id, listing_path) = test.create_listing(&seller_kp, &listing).await?;
    let moderation_tag = tag_on_listing(&seller_id, &listing_id, MODERATED_LABEL);
    test.put(&moderator_kp, &moderation_tag.hs_path(), &moderation_tag)
        .await?;
    assert_hidden(&seller_id, &listing_id).await;

    // A second moderation record for the same listing (another tag id)
    ModeratedListing::put(
        &seller_id,
        &listing_id,
        &listing_uri_builder(seller_id.clone(), listing_id.clone()),
        &moderator_id,
        "second-tag",
        "moderated",
        Utc::now().timestamp_millis(),
    )
    .await?;

    test.del(&moderator_kp, &moderation_tag.hs_path()).await?;
    assert!(ModeratedListing::is_moderated(&seller_id, &listing_id).await?);
    assert_hidden(&seller_id, &listing_id).await;

    assert!(
        release_moderation(
            &PubkyId::try_from(moderator_id.as_str()).map_err(anyhow::Error::msg)?,
            "second-tag"
        )
        .await?
    );
    assert!(!ModeratedListing::is_moderated(&seller_id, &listing_id).await?);
    assert_listed(&seller_id, &listing_id).await;

    test.del(&seller_kp, &listing_path).await?;
    Ok(())
}

#[tokio_shared_rt::test(shared)]
async fn removing_the_tag_does_not_resurrect_a_listing_the_seller_deleted() -> Result<()> {
    let mut test = WatcherTest::setup().await?;
    let seller_kp = Keypair::random();
    let seller_id = test
        .create_user(&seller_kp, &seller_profile("Watcher:ModGone:Seller"))
        .await?;
    let moderator_kp = moderator_keypair().await;
    test.create_user(&moderator_kp, &seller_profile("Watcher:ModGone:Moderator"))
        .await?;

    let listing = test_listing(
        &seller_id,
        "Deleted while moderated",
        "fashion",
        PubkyAppListingCondition::New,
        2_000,
    );
    let (listing_id, listing_path) = test.create_listing(&seller_kp, &listing).await?;
    let moderation_tag = tag_on_listing(&seller_id, &listing_id, MODERATED_LABEL);
    test.put(&moderator_kp, &moderation_tag.hs_path(), &moderation_tag)
        .await?;
    test.del(&seller_kp, &listing_path).await?;

    test.del(&moderator_kp, &moderation_tag.hs_path()).await?;
    assert!(!ModeratedListing::is_moderated(&seller_id, &listing_id).await?);
    assert_hidden(&seller_id, &listing_id).await;
    Ok(())
}

#[tokio_shared_rt::test(shared)]
async fn marker_written_while_a_listing_is_being_indexed_removes_it_and_graph_reads_exclude_it(
) -> Result<()> {
    let mut test = WatcherTest::setup().await?;
    let seller_kp = Keypair::random();
    let seller_id = test
        .create_user(&seller_kp, &seller_profile("Watcher:ModRace:Seller"))
        .await?;
    let listing = test_listing(
        &seller_id,
        "Race boots",
        "fashion",
        PubkyAppListingCondition::New,
        4_000,
    );
    let (listing_id, listing_path) = test.create_listing(&seller_kp, &listing).await?;
    assert_listed(&seller_id, &listing_id).await;

    // A moderator tag handled elsewhere has written its marker, but its removal
    // of the listing has not run yet.
    ModeratedListing::put(
        &seller_id,
        &listing_id,
        &listing_uri_builder(seller_id.clone(), listing_id.clone()),
        "moderator",
        "racing-tag",
        "moderated",
        Utc::now().timestamp_millis(),
    )
    .await?;

    // Graph-backed reads already exclude it
    assert!(ListingDetails::get_from_graph(&seller_id, &listing_id)
        .await?
        .is_none());
    let graph_filtered = ListingStream::get_listings(
        ListingStreamFilters {
            seller_id: Some(seller_id.clone()),
            condition: Some(PubkyAppListingCondition::New),
            ..Default::default()
        },
        Pagination::default(),
        SortOrder::Descending,
        ListingStreamSorting::Timeline,
    )
    .await?;
    assert!(graph_filtered.is_none_or(|stream| stream.0.is_empty()));

    // The seller's next write finishes the removal instead of re-adding the listing
    let mut edited = listing.clone();
    edited.listing_id = listing_id.clone();
    edited.revision = 2;
    edited.updated_at = "2025-01-02T00:00:00Z".to_string();
    test.put(&seller_kp, &listing_path, &edited).await?;
    assert_hidden(&seller_id, &listing_id).await;

    ModeratedListing::delete("moderator", "racing-tag").await?;
    test.del(&seller_kp, &listing_path).await?;
    Ok(())
}

#[tokio_shared_rt::test(shared)]
async fn moderation_leaves_the_sellers_other_listings_alone() -> Result<()> {
    let mut test = WatcherTest::setup().await?;
    let seller_kp = Keypair::random();
    let seller_id = test
        .create_user(&seller_kp, &seller_profile("Watcher:ModScope:Seller"))
        .await?;
    let moderator_kp = moderator_keypair().await;
    test.create_user(&moderator_kp, &seller_profile("Watcher:ModScope:Moderator"))
        .await?;

    let listing = test_listing(
        &seller_id,
        "Kept boots",
        "fashion",
        PubkyAppListingCondition::New,
        1_000,
    );
    let (kept_id, kept_path) = test.create_listing(&seller_kp, &listing).await?;
    let (hidden_id, hidden_path) = test.create_listing(&seller_kp, &listing).await?;

    let moderation_tag = tag_on_listing(&seller_id, &hidden_id, MODERATED_LABEL);
    test.put(&moderator_kp, &moderation_tag.hs_path(), &moderation_tag)
        .await?;

    assert_hidden(&seller_id, &hidden_id).await;
    assert_listed(&seller_id, &kept_id).await;
    assert_eq!(seller_stream_ids(&seller_id).await, vec![kept_id.clone()]);

    test.del(&moderator_kp, &moderation_tag.hs_path()).await?;
    test.del(&seller_kp, &hidden_path).await?;
    test.del(&seller_kp, &kept_path).await?;
    Ok(())
}

/// Every ordering of `items`.
fn permutations(items: &[String]) -> Vec<Vec<String>> {
    if items.len() <= 1 {
        return vec![items.to_vec()];
    }
    let mut orderings = Vec::new();
    for index in 0..items.len() {
        let mut rest = items.to_vec();
        let head = rest.remove(index);
        for mut tail in permutations(&rest) {
            tail.insert(0, head.clone());
            orderings.push(tail);
        }
    }
    orderings
}

#[tokio_shared_rt::test(shared)]
async fn a_moderated_listing_stays_out_when_the_whole_index_is_rebuilt_in_any_event_order(
) -> Result<()> {
    let mut test = WatcherTest::setup().await?;
    let seller_kp = Keypair::random();
    let seller_id = test
        .create_user(&seller_kp, &seller_profile("Watcher:ModRebuild:Seller"))
        .await?;
    let moderator_kp = moderator_keypair().await;
    let moderator_id = test
        .create_user(
            &moderator_kp,
            &seller_profile("Watcher:ModRebuild:Moderator"),
        )
        .await?;

    let listing = test_listing(
        &seller_id,
        "Rebuilt boots",
        "fashion",
        PubkyAppListingCondition::New,
        9_000,
    );
    let (hidden_id, hidden_path) = test.create_listing(&seller_kp, &listing).await?;
    let (kept_id, kept_path) = test.create_listing(&seller_kp, &listing).await?;
    let moderation_tag = tag_on_listing(&seller_id, &hidden_id, MODERATED_LABEL);
    test.put(&moderator_kp, &moderation_tag.hs_path(), &moderation_tag)
        .await?;
    assert_hidden(&seller_id, &hidden_id).await;
    assert_listed(&seller_id, &kept_id).await;

    let profile_line = format!("PUT {}", user_uri_builder(seller_id.clone()));
    let hidden_line = format!(
        "PUT {}",
        listing_uri_builder(seller_id.clone(), hidden_id.clone())
    );
    let kept_line = format!(
        "PUT {}",
        listing_uri_builder(seller_id.clone(), kept_id.clone())
    );
    let tag_line = format!("PUT {}", tag_event_uri(&moderator_id, &moderation_tag));
    let tag_id = moderation_tag.create_id();
    let moderation = Arc::new(default_moderation_tests());
    let seller = PubkyId::try_from(seller_id.as_str()).map_err(anyhow::Error::msg)?;

    let orderings = permutations(&[
        profile_line.clone(),
        hidden_line.clone(),
        kept_line.clone(),
        tag_line.clone(),
    ]);
    assert_eq!(orderings.len(), 24);

    for order in orderings {
        // A rebuild starts from clean databases: wipe the marker, the listings
        // and the seller's user
        ModeratedListing::delete(&moderator_id, &tag_id).await?;
        for listing_id in [&hidden_id, &kept_id] {
            nexus_watcher::events::handlers::listing::del(seller.clone(), listing_id.clone())
                .await?;
        }
        let _ = nexus_watcher::events::handlers::user::del(seller.clone()).await;
        assert!(!ModeratedListing::is_moderated(&seller_id, &hidden_id).await?);

        // Events whose dependency is not there yet wait in the retry queue; the
        // second pass is the retry
        for pass in 0..2 {
            for line in &order {
                if pass == 1 && line == &tag_line {
                    continue;
                }
                match retrieve_and_handle_event_line(line, moderation.clone()).await {
                    Ok(()) | Err(EventProcessorError::SkipIndexing) => {}
                    Err(e) if format!("{e:?}").contains("MissingDependency") => {}
                    Err(e) => return Err(anyhow::anyhow!("{e:?} replaying {line}")),
                }
            }
        }

        assert!(
            ModeratedListing::is_moderated(&seller_id, &hidden_id).await?,
            "the marker is rebuilt from the moderator's tag: {order:?}"
        );
        assert_hidden(&seller_id, &hidden_id).await;
        assert_listed(&seller_id, &kept_id).await;
        assert_eq!(
            seller_stream_ids(&seller_id).await,
            vec![kept_id.clone()],
            "only the unmoderated listing is served after a rebuild in the order {order:?}"
        );
    }

    test.del(&moderator_kp, &moderation_tag.hs_path()).await?;
    test.del(&seller_kp, &hidden_path).await?;
    test.del(&seller_kp, &kept_path).await?;
    Ok(())
}

/// Minimal RESP2 TCP proxy in front of `127.0.0.1:6379` that injects a real
/// `-ERR` reply whenever an incoming command targets a configured key
/// substring while forwarding all other commands transparently.
pub(super) struct FaultyRedisProxy {
    pub(super) port: u16,
    fail_key_substr: Arc<std::sync::Mutex<Option<String>>>,
    pub(super) intercepted: Arc<std::sync::atomic::AtomicUsize>,
    _task: tokio::task::JoinHandle<()>,
}

impl FaultyRedisProxy {
    pub(super) async fn start() -> Result<Self> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let port = listener.local_addr()?.port();
        let fail_key_substr: Arc<std::sync::Mutex<Option<String>>> =
            Arc::new(std::sync::Mutex::new(None));
        let intercepted = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let fail_ref = Arc::clone(&fail_key_substr);
        let intercepted_ref = Arc::clone(&intercepted);

        let task = tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let fail_ref = Arc::clone(&fail_ref);
                let intercepted_ref = Arc::clone(&intercepted_ref);
                tokio::spawn(async move {
                    let _ = Self::handle_conn(client, fail_ref, intercepted_ref).await;
                });
            }
        });

        Ok(Self {
            port,
            fail_key_substr,
            intercepted,
            _task: task,
        })
    }

    pub(super) fn fail_on_key_substring(&self, needle: Option<String>) {
        *self.fail_key_substr.lock().expect("proxy mutex") = needle;
    }

    async fn handle_conn(
        client: tokio::net::TcpStream,
        fail_key_substr: Arc<std::sync::Mutex<Option<String>>>,
        intercepted: Arc<std::sync::atomic::AtomicUsize>,
    ) -> std::io::Result<()> {
        use tokio::io::{AsyncWriteExt, BufReader};

        let upstream = tokio::net::TcpStream::connect("127.0.0.1:6379").await?;
        let (client_rx, mut client_tx) = client.into_split();
        let (upstream_rx, mut upstream_tx) = upstream.into_split();
        let mut client_reader = BufReader::new(client_rx);
        let mut upstream_reader = BufReader::new(upstream_rx);

        loop {
            let mut cmd_buf = Vec::new();
            if !read_resp_value(&mut client_reader, &mut cmd_buf).await? {
                break;
            }
            let should_fail = {
                let guard = fail_key_substr.lock().expect("proxy mutex");
                guard.as_deref().is_some_and(|needle| {
                    cmd_buf
                        .windows(needle.len())
                        .any(|window| window == needle.as_bytes())
                })
            };
            if should_fail {
                intercepted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                client_tx
                    .write_all(b"-ERR simulated redis invalidation blip\r\n")
                    .await?;
                client_tx.flush().await?;
                continue;
            }
            upstream_tx.write_all(&cmd_buf).await?;
            upstream_tx.flush().await?;

            let mut reply_buf = Vec::new();
            if !read_resp_value(&mut upstream_reader, &mut reply_buf).await? {
                break;
            }
            client_tx.write_all(&reply_buf).await?;
            client_tx.flush().await?;
        }
        Ok(())
    }
}

fn read_resp_value<'a>(
    reader: &'a mut tokio::io::BufReader<tokio::net::tcp::OwnedReadHalf>,
    out: &'a mut Vec<u8>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = std::io::Result<bool>> + Send + 'a>> {
    Box::pin(async move {
        use tokio::io::{AsyncBufReadExt, AsyncReadExt};

        let mut line = Vec::new();
        let n = reader.read_until(b'\n', &mut line).await?;
        if n == 0 {
            return Ok(false);
        }
        out.extend_from_slice(&line);
        let trimmed = std::str::from_utf8(&line)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?
            .trim_end_matches(&['\r', '\n'][..]);
        let Some(prefix) = trimmed.as_bytes().first().copied() else {
            return Ok(false);
        };
        match prefix {
            b'+' | b'-' | b':' => Ok(true),
            b'$' => {
                let len: isize = trimmed[1..]
                    .parse()
                    .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
                if len >= 0 {
                    let mut payload = vec![0u8; (len as usize) + 2];
                    reader.read_exact(&mut payload).await?;
                    out.extend_from_slice(&payload);
                }
                Ok(true)
            }
            b'*' => {
                let count: isize = trimmed[1..]
                    .parse()
                    .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
                for _ in 0..count.max(0) {
                    if !read_resp_value(reader, out).await? {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            _ => Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("unexpected RESP prefix byte {prefix}"),
            )),
        }
    })
}

pub(super) async fn init_stack_with_faulty_redis() -> Result<FaultyRedisProxy> {
    use nexus_common::db::{
        ConnectionUrl, Neo4JConfig, Neo4jConnector, RedisConnector, REDIS_CONNECTOR,
    };

    assert!(
        REDIS_CONNECTOR.get().is_none(),
        "run nexus-watcher tests via cargo nextest so REDIS_CONNECTOR binds to the fault proxy"
    );
    let proxy = FaultyRedisProxy::start().await?;
    let redis_url = ConnectionUrl::from(format!("redis://127.0.0.1:{}", proxy.port));
    RedisConnector::init(&redis_url)
        .await
        .map_err(|e| anyhow::anyhow!("RedisConnector::init failed: {e}"))?;
    Neo4jConnector::init(&Neo4JConfig::default())
        .await
        .map_err(|e| anyhow::anyhow!("Neo4jConnector::init failed: {e}"))?;
    Ok(proxy)
}

#[tokio_shared_rt::test(shared)]
async fn listing_moderate_deletes_listing_even_when_cache_invalidation_fails() -> Result<()> {
    use nexus_common::models::marketplace::{listing_moderation_cache_key, ListingModerationState};
    use std::sync::atomic::Ordering;

    let proxy = init_stack_with_faulty_redis().await?;

    let seller_kp = Keypair::random();
    let seller_id = seller_kp.public_key().to_z32();
    let seller_pubky = PubkyId::try_from(seller_id.as_str()).map_err(anyhow::Error::msg)?;
    let moderator_pubky = PubkyId::try_from(Keypair::random().public_key().to_z32().as_str())
        .map_err(anyhow::Error::msg)?;

    nexus_watcher::events::handlers::user::sync_put(
        seller_profile("Watcher:ModRedisBlip:Seller"),
        seller_pubky.clone(),
    )
    .await?;

    let listing_a = test_listing(
        &seller_id,
        "Listing surviving Redis blip",
        "electronics",
        PubkyAppListingCondition::New,
        5_000,
    );
    let listing_a_id = listing_a.create_id();
    let listing_a_details =
        ListingDetails::from_homeserver(listing_a, &seller_pubky, &listing_a_id);
    listing_a_details.put_to_graph().await?;
    listing_a_details.put_to_index(false).await?;
    assert_listed(&seller_id, &listing_a_id).await;

    // Warm the listing moderation cache before the takedown.
    let initial = ListingModerationState::get(&seller_id, &listing_a_id).await?;
    assert!(!initial.moderated);

    // Inject a real Redis error ONLY on the listing moderation invalidation key.
    let listing_cache_key = listing_moderation_cache_key(&seller_id, &listing_a_id);
    proxy.fail_on_key_substring(Some(listing_cache_key.clone()));

    let tag_id = "redis-blip-listing-tag";
    nexus_watcher::events::handlers::listing::moderate(
        seller_pubky.clone(),
        listing_a_id.clone(),
        &moderator_pubky,
        tag_id,
        MODERATED_LABEL,
    )
    .await?;

    proxy.fail_on_key_substring(None);

    assert!(
        proxy.intercepted.load(Ordering::SeqCst) >= 1,
        "proxy must have intercepted and failed the cache invalidation command"
    );
    assert!(
        ModeratedListing::is_moderated(&seller_id, &listing_a_id).await?,
        "Neo4j moderation marker must remain committed"
    );
    // Downstream `listing::del` must have completed despite the invalidation error.
    assert_hidden(&seller_id, &listing_a_id).await;
    assert!(
        seller_stream_ids(&seller_id).await.is_empty(),
        "listing must be removed from seller stream timelines"
    );

    // Also verify retargeting `ModeratedListing::put` returns Ok(()) when Redis
    // fails on both the new and previous targets.
    let listing_b_id = "B0AAAAAAAAAAA".to_string();
    proxy.fail_on_key_substring(Some("Marketplace:Moderation:Listing:".to_string()));
    let before = proxy.intercepted.load(Ordering::SeqCst);
    ModeratedListing::put(
        &seller_id,
        &listing_b_id,
        &listing_uri_builder(seller_id.clone(), listing_b_id.clone()),
        &moderator_pubky,
        tag_id,
        MODERATED_LABEL,
        Utc::now().timestamp_millis(),
    )
    .await?;
    proxy.fail_on_key_substring(None);
    assert!(
        proxy.intercepted.load(Ordering::SeqCst) >= before + 2,
        "retargeting put must attempt best-effort invalidation of both new and old targets"
    );
    assert!(ModeratedListing::is_moderated(&seller_id, &listing_b_id).await?);

    // Cleanup markers and user.
    ModeratedListing::delete(&moderator_pubky, tag_id).await?;
    nexus_watcher::events::handlers::user::del(seller_pubky).await?;
    Ok(())
}

#[tokio_shared_rt::test(shared)]
async fn moderated_listing_delete_succeeds_when_cache_invalidation_fails() -> Result<()> {
    use nexus_common::models::marketplace::{listing_moderation_cache_key, ListingModerationState};
    use std::sync::atomic::Ordering;

    let proxy = init_stack_with_faulty_redis().await?;
    let seller_id = Keypair::random().public_key().to_z32();
    let moderator_id = Keypair::random().public_key().to_z32();
    let listing_id = "D0AAAAAAAAAAA";
    let tag_id = "redis-blip-delete-listing-tag";

    ModeratedListing::put(
        &seller_id,
        listing_id,
        &listing_uri_builder(seller_id.clone(), listing_id.to_string()),
        &moderator_id,
        tag_id,
        MODERATED_LABEL,
        Utc::now().timestamp_millis(),
    )
    .await?;
    assert!(ModeratedListing::is_moderated(&seller_id, listing_id).await?);

    // Warm the moderated flag in Redis before releasing.
    let before_release = ListingModerationState::get(&seller_id, listing_id).await?;
    assert!(before_release.listing_moderated);

    // Inject a real Redis error during `ModeratedListing::delete` invalidation.
    let cache_key = listing_moderation_cache_key(&seller_id, listing_id);
    proxy.fail_on_key_substring(Some(cache_key));
    let before = proxy.intercepted.load(Ordering::SeqCst);
    ModeratedListing::delete(&moderator_id, tag_id).await?;
    proxy.fail_on_key_substring(None);

    assert!(
        proxy.intercepted.load(Ordering::SeqCst) > before,
        "proxy must have intercepted and failed listing delete cache invalidation"
    );
    assert!(
        !ModeratedListing::is_moderated(&seller_id, listing_id).await?,
        "Neo4j ModeratedListing marker must be removed despite Redis invalidation failure"
    );
    Ok(())
}
