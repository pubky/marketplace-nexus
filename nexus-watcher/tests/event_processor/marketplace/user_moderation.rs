use super::moderation::{
    assert_hidden, assert_listed, moderator_keypair, seller_profile, seller_stream_ids,
    tag_event_uri, tag_on_listing, MODERATED_LABEL,
};
use super::utils::{test_listing, test_shop};
use crate::event_processor::utils::default_moderation_tests;
use crate::event_processor::utils::watcher::{
    retrieve_and_handle_event_line, HomeserverHashIdPath, HomeserverPath, WatcherTest,
};
use anyhow::Result;
use chrono::Utc;
use nexus_common::models::event::EventProcessorError;
use nexus_common::models::marketplace::{
    ListingDetails, ListingModerationState, ModeratedListing, ModeratedUser, ShopDetails,
};
use nexus_common::models::user::UserDetails;
use nexus_watcher::events::handlers;
use pubky::Keypair;
use pubky_app_specs::{
    listing_uri_builder, shop_uri_builder, traits::HashId, user_uri_builder,
    PubkyAppListingCondition, PubkyAppShop, PubkyAppTag, PubkyAppUser, PubkyId,
};
use std::sync::Arc;

fn tag_on_user(user_id: &str, label: &str) -> PubkyAppTag {
    PubkyAppTag {
        uri: user_uri_builder(user_id.to_string()),
        label: label.to_string(),
        created_at: Utc::now().timestamp_millis(),
    }
}

fn pubky_id(id: &str) -> PubkyId {
    PubkyId::try_from(id).expect("valid pubky id")
}

/// Asserts no part of the index serves the shop.
async fn assert_shop_hidden(owner_id: &str) {
    assert!(ShopDetails::get_from_graph(owner_id)
        .await
        .unwrap()
        .is_none());
    assert!(ShopDetails::get_from_index(owner_id)
        .await
        .unwrap()
        .is_none());
    assert!(ShopDetails::get_by_id(owner_id).await.unwrap().is_none());
}

/// Asserts the shop is in the graph and the details cache.
async fn assert_shop_listed(owner_id: &str) {
    assert!(ShopDetails::get_from_graph(owner_id)
        .await
        .unwrap()
        .is_some());
    assert!(ShopDetails::get_from_index(owner_id)
        .await
        .unwrap()
        .is_some());
}

/// Tolerates what the processor would put in the retry queue: a tag handled
/// before the user it names is indexed, and an event whose owner is not
/// indexed yet.
async fn replay(line: &str) -> Result<()> {
    match retrieve_and_handle_event_line(line, Arc::new(default_moderation_tests())).await {
        Ok(()) | Err(EventProcessorError::SkipIndexing) => Ok(()),
        Err(e) if format!("{e:?}").contains("MissingDependency") => Ok(()),
        Err(e) => Err(anyhow::anyhow!("{e:?}")),
    }
}

struct Seller {
    kp: Keypair,
    id: String,
}

async fn seller_with_shop_and_listings(
    test: &mut WatcherTest,
    name: &str,
    listing_count: usize,
) -> Result<(Seller, Vec<(String, pubky::ResourcePath)>)> {
    let kp = Keypair::random();
    let id = test.create_user(&kp, &seller_profile(name)).await?;
    test.put(&kp, &PubkyAppShop::hs_path(), &test_shop(&id))
        .await?;
    let mut listings = Vec::new();
    for index in 0..listing_count {
        let listing = test_listing(
            &id,
            &format!("{name} boots {index}"),
            "fashion",
            PubkyAppListingCondition::New,
            10_000 + index as i64,
        );
        listings.push(test.create_listing(&kp, &listing).await?);
    }
    Ok((Seller { kp, id }, listings))
}

#[tokio_shared_rt::test(shared)]
async fn moderating_a_user_removes_their_shop_and_every_listing_and_keeps_them_out() -> Result<()> {
    let mut test = WatcherTest::setup().await?;
    let (seller, listings) =
        seller_with_shop_and_listings(&mut test, "Watcher:ModUser:Seller", 2).await?;
    let (bystander, bystander_listings) =
        seller_with_shop_and_listings(&mut test, "Watcher:ModUser:Bystander", 1).await?;
    let moderator_kp = moderator_keypair().await;
    let moderator_id = test
        .create_user(&moderator_kp, &seller_profile("Watcher:ModUser:Moderator"))
        .await?;

    assert_shop_listed(&seller.id).await;
    for (listing_id, _) in &listings {
        assert_listed(&seller.id, listing_id).await;
    }

    // The moderator tags the seller's profile
    let moderation_tag = tag_on_user(&seller.id, MODERATED_LABEL);
    test.put(&moderator_kp, &moderation_tag.hs_path(), &moderation_tag)
        .await?;

    assert_shop_hidden(&seller.id).await;
    for (listing_id, _) in &listings {
        assert_hidden(&seller.id, listing_id).await;
    }
    assert!(seller_stream_ids(&seller.id).await.is_empty());
    assert!(ModeratedUser::is_moderated(&seller.id).await?);
    assert!(UserDetails::get_by_id(&seller.id).await?.is_none());
    assert_eq!(
        ListingModerationState::get(&seller.id, &listings[0].0).await?,
        ListingModerationState {
            moderated: true,
            listing_moderated: false,
            seller_moderated: true,
        }
    );

    // Other sellers are untouched
    assert_shop_listed(&bystander.id).await;
    assert_listed(&bystander.id, &bystander_listings[0].0).await;
    assert_eq!(
        ListingModerationState::get(&bystander.id, &bystander_listings[0].0).await?,
        ListingModerationState {
            moderated: false,
            listing_moderated: false,
            seller_moderated: false,
        }
    );

    // The seller keeps publishing: a new profile, an edited shop, an edited
    // listing and a new listing. None of the shop or listings comes back.
    test.put(
        &seller.kp,
        &PubkyAppUser::hs_path(),
        &seller_profile("Watcher:ModUser:Seller again"),
    )
    .await?;
    let mut shop = test_shop(&seller.id);
    shop.name = "Edited while moderated".to_string();
    shop.revision = 2;
    shop.updated_at = "2025-01-02T00:00:00Z".to_string();
    test.put(&seller.kp, &PubkyAppShop::hs_path(), &shop)
        .await?;
    let mut edited = test_listing(
        &seller.id,
        "Edited while moderated",
        "fashion",
        PubkyAppListingCondition::New,
        1_000,
    );
    edited.listing_id = listings[0].0.clone();
    edited.revision = 2;
    edited.updated_at = "2025-01-02T00:00:00Z".to_string();
    test.put(&seller.kp, &listings[0].1, &edited).await?;
    let fresh = test_listing(
        &seller.id,
        "Published while moderated",
        "fashion",
        PubkyAppListingCondition::New,
        2_000,
    );
    let (fresh_id, fresh_path) = test.create_listing(&seller.kp, &fresh).await?;

    assert_shop_hidden(&seller.id).await;
    assert_hidden(&seller.id, &listings[0].0).await;
    assert_hidden(&seller.id, &fresh_id).await;
    assert!(seller_stream_ids(&seller.id).await.is_empty());
    assert!(
        ListingModerationState::get(&seller.id, &fresh_id)
            .await?
            .moderated,
        "a listing the index never held is still moderated through its seller"
    );

    // The moderator removes the tag: the seller's latest records are back
    test.del(&moderator_kp, &moderation_tag.hs_path()).await?;
    assert!(!ModeratedUser::is_moderated(&seller.id).await?);
    let restored_shop = ShopDetails::get_by_id(&seller.id)
        .await?
        .expect("restored shop");
    assert_eq!(restored_shop.name, "Edited while moderated");
    assert_listed(&seller.id, &listings[0].0).await;
    assert_listed(&seller.id, &listings[1].0).await;
    assert_listed(&seller.id, &fresh_id).await;
    assert_eq!(
        ListingDetails::get_by_id(&seller.id, &listings[0].0)
            .await?
            .expect("restored listing")
            .title,
        "Edited while moderated"
    );
    assert_eq!(
        UserDetails::get_by_id(&seller.id)
            .await?
            .expect("restored user")
            .name,
        "Watcher:ModUser:Seller again"
    );
    assert!(
        !ListingModerationState::get(&seller.id, &fresh_id)
            .await?
            .moderated
    );

    test.del(&seller.kp, &fresh_path).await?;
    test.del(&seller.kp, &PubkyAppShop::hs_path()).await?;
    for (_, path) in &listings {
        test.del(&seller.kp, path).await?;
    }
    for (_, path) in &bystander_listings {
        test.del(&bystander.kp, path).await?;
    }
    test.del(&bystander.kp, &PubkyAppShop::hs_path()).await?;
    let _ = moderator_id;
    Ok(())
}

#[tokio_shared_rt::test(shared)]
async fn a_moderated_user_stays_out_when_the_index_is_rebuilt_in_any_event_order() -> Result<()> {
    let mut test = WatcherTest::setup().await?;
    let (seller, listings) =
        seller_with_shop_and_listings(&mut test, "Watcher:ModUserRebuild:Seller", 2).await?;
    let moderator_kp = moderator_keypair().await;
    let moderator_id = test
        .create_user(
            &moderator_kp,
            &seller_profile("Watcher:ModUserRebuild:Moderator"),
        )
        .await?;
    let moderation_tag = tag_on_user(&seller.id, MODERATED_LABEL);
    test.put(&moderator_kp, &moderation_tag.hs_path(), &moderation_tag)
        .await?;
    assert_shop_hidden(&seller.id).await;

    let profile_line = format!("PUT {}", user_uri_builder(seller.id.clone()));
    let shop_line = format!("PUT {}", shop_uri_builder(seller.id.clone()));
    let listing_lines: Vec<String> = listings
        .iter()
        .map(|(listing_id, _)| {
            format!(
                "PUT {}",
                listing_uri_builder(seller.id.clone(), listing_id.clone())
            )
        })
        .collect();
    let tag_line = format!("PUT {}", tag_event_uri(&moderator_id, &moderation_tag));
    let tag_id = moderation_tag.create_id();

    let mut in_order = vec![profile_line.clone(), shop_line.clone()];
    in_order.extend(listing_lines.clone());
    in_order.push(tag_line.clone());

    // The order the homeserver recorded them in, the reverse, and the tag first
    // and last among the seller's records
    let mut reversed = in_order.clone();
    reversed.reverse();
    let mut tag_first = vec![tag_line.clone(), profile_line.clone(), shop_line.clone()];
    tag_first.extend(listing_lines.clone());
    let mut tag_between = vec![profile_line.clone(), tag_line.clone(), shop_line.clone()];
    tag_between.extend(listing_lines.clone());

    for order in [in_order, reversed, tag_first, tag_between] {
        // A rebuild starts from clean databases: wipe the marker, the shop, the
        // listings and the user
        ModeratedUser::delete(&moderator_id, &tag_id).await?;
        for (listing_id, _) in &listings {
            handlers::listing::del(pubky_id(&seller.id), listing_id.clone()).await?;
        }
        handlers::shop::del(pubky_id(&seller.id)).await?;
        let _ = handlers::user::del(pubky_id(&seller.id)).await;
        assert!(!ModeratedUser::is_moderated(&seller.id).await?);

        for line in &order {
            replay(line).await?;
        }
        // The retry queue runs the events that waited for the user again
        for line in order.iter().filter(|line| *line != &tag_line) {
            replay(line).await?;
        }

        assert!(
            ModeratedUser::is_moderated(&seller.id).await?,
            "the marker is rebuilt from the moderator's tag: {order:?}"
        );
        assert_shop_hidden(&seller.id).await;
        for (listing_id, _) in &listings {
            assert_hidden(&seller.id, listing_id).await;
        }
        assert!(seller_stream_ids(&seller.id).await.is_empty());
    }

    test.del(&moderator_kp, &moderation_tag.hs_path()).await?;
    assert_shop_listed(&seller.id).await;
    for (listing_id, _) in &listings {
        assert_listed(&seller.id, listing_id).await;
    }
    test.del(&seller.kp, &PubkyAppShop::hs_path()).await?;
    for (_, path) in &listings {
        test.del(&seller.kp, path).await?;
    }
    Ok(())
}

#[tokio_shared_rt::test(shared)]
async fn a_user_stays_hidden_until_every_moderation_tag_is_removed() -> Result<()> {
    let mut test = WatcherTest::setup().await?;
    let (seller, listings) =
        seller_with_shop_and_listings(&mut test, "Watcher:ModUserTwo:Seller", 1).await?;
    let moderator_kp = moderator_keypair().await;
    let moderator_id = test
        .create_user(
            &moderator_kp,
            &seller_profile("Watcher:ModUserTwo:Moderator"),
        )
        .await?;
    let moderation_tag = tag_on_user(&seller.id, MODERATED_LABEL);
    test.put(&moderator_kp, &moderation_tag.hs_path(), &moderation_tag)
        .await?;
    assert_shop_hidden(&seller.id).await;

    // A second moderation record for the same user (another tag id)
    ModeratedUser::put(
        &seller.id,
        &user_uri_builder(seller.id.clone()),
        &moderator_id,
        "second-tag",
        "moderated",
        Utc::now().timestamp_millis(),
    )
    .await?;

    test.del(&moderator_kp, &moderation_tag.hs_path()).await?;
    assert!(ModeratedUser::is_moderated(&seller.id).await?);
    assert_shop_hidden(&seller.id).await;
    assert_hidden(&seller.id, &listings[0].0).await;

    assert!(handlers::user::release_moderation(&pubky_id(&moderator_id), "second-tag").await?);
    assert!(!ModeratedUser::is_moderated(&seller.id).await?);
    assert_shop_listed(&seller.id).await;
    assert_listed(&seller.id, &listings[0].0).await;

    test.del(&seller.kp, &PubkyAppShop::hs_path()).await?;
    test.del(&seller.kp, &listings[0].1).await?;
    Ok(())
}

#[tokio_shared_rt::test(shared)]
async fn releasing_a_user_keeps_a_listing_hidden_by_its_own_moderator_tag() -> Result<()> {
    let mut test = WatcherTest::setup().await?;
    let (seller, listings) =
        seller_with_shop_and_listings(&mut test, "Watcher:ModUserBoth:Seller", 2).await?;
    let moderator_kp = moderator_keypair().await;
    test.create_user(
        &moderator_kp,
        &seller_profile("Watcher:ModUserBoth:Moderator"),
    )
    .await?;

    let listing_tag = tag_on_listing(&seller.id, &listings[1].0, MODERATED_LABEL);
    test.put(&moderator_kp, &listing_tag.hs_path(), &listing_tag)
        .await?;
    let user_tag = tag_on_user(&seller.id, MODERATED_LABEL);
    test.put(&moderator_kp, &user_tag.hs_path(), &user_tag)
        .await?;
    assert_shop_hidden(&seller.id).await;
    assert_hidden(&seller.id, &listings[0].0).await;
    assert_hidden(&seller.id, &listings[1].0).await;

    // Releasing the user restores the shop and the unmoderated listing only
    test.del(&moderator_kp, &user_tag.hs_path()).await?;
    assert_shop_listed(&seller.id).await;
    assert_listed(&seller.id, &listings[0].0).await;
    assert_hidden(&seller.id, &listings[1].0).await;
    assert!(ModeratedListing::is_moderated(&seller.id, &listings[1].0).await?);
    assert_eq!(
        seller_stream_ids(&seller.id).await,
        vec![listings[0].0.clone()]
    );

    // Releasing the listing restores it
    test.del(&moderator_kp, &listing_tag.hs_path()).await?;
    assert_listed(&seller.id, &listings[1].0).await;

    test.del(&seller.kp, &PubkyAppShop::hs_path()).await?;
    for (_, path) in &listings {
        test.del(&seller.kp, path).await?;
    }
    Ok(())
}

#[tokio_shared_rt::test(shared)]
async fn releasing_a_listing_does_not_resurrect_it_while_its_seller_is_moderated() -> Result<()> {
    let mut test = WatcherTest::setup().await?;
    let (seller, listings) =
        seller_with_shop_and_listings(&mut test, "Watcher:ModUserSeller:Seller", 1).await?;
    let moderator_kp = moderator_keypair().await;
    let moderator_id = test
        .create_user(
            &moderator_kp,
            &seller_profile("Watcher:ModUserSeller:Moderator"),
        )
        .await?;

    let user_tag = tag_on_user(&seller.id, MODERATED_LABEL);
    test.put(&moderator_kp, &user_tag.hs_path(), &user_tag)
        .await?;
    ModeratedListing::put(
        &seller.id,
        &listings[0].0,
        &listing_uri_builder(seller.id.clone(), listings[0].0.clone()),
        &moderator_id,
        "listing-tag",
        "moderated",
        Utc::now().timestamp_millis(),
    )
    .await?;

    assert!(handlers::listing::release_moderation(&pubky_id(&moderator_id), "listing-tag").await?);
    assert!(!ModeratedListing::is_moderated(&seller.id, &listings[0].0).await?);
    assert!(ModeratedUser::is_moderated(&seller.id).await?);
    assert_hidden(&seller.id, &listings[0].0).await;

    test.del(&moderator_kp, &user_tag.hs_path()).await?;
    assert_listed(&seller.id, &listings[0].0).await;

    test.del(&seller.kp, &PubkyAppShop::hs_path()).await?;
    test.del(&seller.kp, &listings[0].1).await?;
    Ok(())
}

#[tokio_shared_rt::test(shared)]
async fn a_user_tag_that_is_not_the_moderators_hides_nothing() -> Result<()> {
    let mut test = WatcherTest::setup().await?;
    let (seller, listings) =
        seller_with_shop_and_listings(&mut test, "Watcher:ModUserNone:Seller", 1).await?;
    let other_kp = Keypair::random();
    test.create_user(&other_kp, &seller_profile("Watcher:ModUserNone:Other"))
        .await?;

    let tag = tag_on_user(&seller.id, MODERATED_LABEL);
    test.put(&other_kp, &tag.hs_path(), &tag).await?;

    assert!(!ModeratedUser::is_moderated(&seller.id).await?);
    assert_shop_listed(&seller.id).await;
    assert_listed(&seller.id, &listings[0].0).await;

    test.del(&other_kp, &tag.hs_path()).await?;
    test.del(&seller.kp, &PubkyAppShop::hs_path()).await?;
    test.del(&seller.kp, &listings[0].1).await?;
    Ok(())
}

#[tokio_shared_rt::test(shared)]
async fn user_moderate_cleans_up_profile_shop_listings_and_reviews_when_cache_invalidation_fails(
) -> Result<()> {
    use super::moderation::init_stack_with_faulty_redis;
    use super::utils::{
        attestor_pubky, sign_attestation, test_attestation_claims, test_attestor_key, test_review,
    };
    use nexus_common::models::marketplace::{
        user_moderation_cache_key, ReviewDetails, ReviewModerationState,
    };
    use nexus_common::models::user::USER_DELETED_SENTINEL;
    use pubky_app_specs::traits::TimestampId;
    use std::sync::atomic::Ordering;

    let proxy = init_stack_with_faulty_redis().await?;

    let seller_id = Keypair::random().public_key().to_z32();
    let other_seller_id = Keypair::random().public_key().to_z32();
    let moderator_id = Keypair::random().public_key().to_z32();
    let seller_pubky = pubky_id(&seller_id);
    let other_seller_pubky = pubky_id(&other_seller_id);
    let moderator_pubky = pubky_id(&moderator_id);

    handlers::user::sync_put(
        seller_profile("Watcher:ModUserRedisBlip:Seller"),
        seller_pubky.clone(),
    )
    .await?;
    handlers::user::sync_put(
        seller_profile("Watcher:ModUserRedisBlip:Other"),
        other_seller_pubky.clone(),
    )
    .await?;

    let seller_shop = ShopDetails::from_homeserver(test_shop(&seller_id), &seller_pubky);
    seller_shop.put_to_graph().await?;
    seller_shop.put_to_index().await?;

    let listing = test_listing(
        &seller_id,
        "Seller listing hidden despite Redis blip",
        "electronics",
        PubkyAppListingCondition::New,
        7_500,
    );
    let listing_id = listing.create_id();
    let listing_details = ListingDetails::from_homeserver(listing, &seller_pubky, &listing_id);
    listing_details.put_to_graph().await?;
    listing_details.put_to_index(false).await?;

    let other_listing = test_listing(
        &other_seller_id,
        "Reviewed counterparty listing",
        "electronics",
        PubkyAppListingCondition::Good,
        3_000,
    );
    let other_listing_id = other_listing.create_id();
    let other_listing_details =
        ListingDetails::from_homeserver(other_listing, &other_seller_pubky, &other_listing_id);
    other_listing_details.put_to_graph().await?;
    other_listing_details.put_to_index(false).await?;

    // Seed a review written by `seller_id` so we verify `refresh_reviewer_moderation` runs.
    let attestor = test_attestor_key();
    let claims = test_attestation_claims(
        &attestor_pubky(&attestor),
        &seller_id,
        &other_seller_id,
        &other_seller_id,
        &other_listing_id,
        'r',
    );
    let mut review = test_review(
        &seller_id,
        &other_seller_id,
        &other_seller_id,
        &other_listing_id,
        5,
        "Review text that must be hidden when seller is moderated",
        &sign_attestation(&claims, &attestor),
    );
    review.order_ref = Some(claims.order_ref);
    let review_id = review.create_id();
    review.review_id = review_id.clone();
    handlers::review::sync_put(review, seller_pubky.clone(), review_id.clone()).await?;

    assert_shop_listed(&seller_id).await;
    assert_listed(&seller_id, &listing_id).await;
    assert!(ReviewDetails::get_from_index(&seller_id, &review_id)
        .await?
        .expect("indexed review")
        .moderation
        .is_none());

    // Warm the seller moderation cache before takedown.
    let initial = ListingModerationState::get(&seller_id, &listing_id).await?;
    assert!(!initial.moderated);

    // Inject a real Redis error ONLY on the seller moderation invalidation key.
    let user_cache_key = user_moderation_cache_key(&seller_id);
    proxy.fail_on_key_substring(Some(user_cache_key));

    let tag_id = "redis-blip-user-tag";
    handlers::user::moderate(
        seller_pubky.clone(),
        &user_uri_builder(seller_id.clone()),
        &moderator_pubky,
        tag_id,
        MODERATED_LABEL,
    )
    .await?;

    proxy.fail_on_key_substring(None);

    assert!(
        proxy.intercepted.load(Ordering::SeqCst) >= 1,
        "proxy must have intercepted and failed the seller cache invalidation command"
    );
    assert!(
        ModeratedUser::is_moderated(&seller_id).await?,
        "Neo4j ModeratedUser marker must remain committed"
    );
    // Downstream cleanup in `user::moderate` must all have executed:
    // 1. review moderation refreshed
    let updated_review = ReviewDetails::get_from_index(&seller_id, &review_id)
        .await?
        .expect("review remains indexed with text hidden");
    assert_eq!(
        updated_review.moderation.as_ref().map(|m| m.state),
        Some(ReviewModerationState::TextHidden),
        "refresh_reviewer_moderation must run even after cache invalidation fails"
    );
    // 2. shop and listings removed from graph, details cache, and streams
    assert_shop_hidden(&seller_id).await;
    assert_hidden(&seller_id, &listing_id).await;
    assert!(seller_stream_ids(&seller_id).await.is_empty());
    // 3. user profile removed or tombstoned as [DELETED]
    let hidden_profile = UserDetails::get_by_id(&seller_id)
        .await?
        .is_none_or(|details| details.name == USER_DELETED_SENTINEL);
    assert!(
        hidden_profile,
        "user::del must hide the seller profile even after cache invalidation fails"
    );

    // Also verify retargeting `ModeratedUser::put` returns Ok(()) when Redis
    // fails on both the new and previous sellers.
    proxy.fail_on_key_substring(Some("Marketplace:Moderation:User:".to_string()));
    let before = proxy.intercepted.load(Ordering::SeqCst);
    ModeratedUser::put(
        &other_seller_id,
        &user_uri_builder(other_seller_id.clone()),
        &moderator_id,
        tag_id,
        MODERATED_LABEL,
        Utc::now().timestamp_millis(),
    )
    .await?;
    proxy.fail_on_key_substring(None);
    assert!(
        proxy.intercepted.load(Ordering::SeqCst) >= before + 2,
        "retargeting user put must attempt best-effort invalidation of both new and old sellers"
    );
    assert!(ModeratedUser::is_moderated(&other_seller_id).await?);

    // Cleanup markers and counterparty records.
    ModeratedUser::delete(&moderator_pubky, tag_id).await?;
    handlers::listing::del(other_seller_pubky.clone(), other_listing_id).await?;
    let _ = handlers::user::del(other_seller_pubky).await;
    let _ = handlers::user::del(seller_pubky).await;
    Ok(())
}

#[tokio_shared_rt::test(shared)]
async fn moderated_user_delete_succeeds_when_cache_invalidation_fails() -> Result<()> {
    use super::moderation::init_stack_with_faulty_redis;
    use nexus_common::models::marketplace::user_moderation_cache_key;
    use std::sync::atomic::Ordering;

    let proxy = init_stack_with_faulty_redis().await?;
    let seller_id = Keypair::random().public_key().to_z32();
    let moderator_id = Keypair::random().public_key().to_z32();
    let listing_id = "D1AAAAAAAAAAA";
    let tag_id = "redis-blip-delete-user-tag";

    ModeratedUser::put(
        &seller_id,
        &user_uri_builder(seller_id.clone()),
        &moderator_id,
        tag_id,
        MODERATED_LABEL,
        Utc::now().timestamp_millis(),
    )
    .await?;
    assert!(ModeratedUser::is_moderated(&seller_id).await?);

    // Warm the moderated seller flag in Redis before releasing.
    let before_release = ListingModerationState::get(&seller_id, listing_id).await?;
    assert!(before_release.seller_moderated);

    // Inject a real Redis error during `ModeratedUser::delete` invalidation.
    let cache_key = user_moderation_cache_key(&seller_id);
    proxy.fail_on_key_substring(Some(cache_key));
    let before = proxy.intercepted.load(Ordering::SeqCst);
    ModeratedUser::delete(&moderator_id, tag_id).await?;
    proxy.fail_on_key_substring(None);

    assert!(
        proxy.intercepted.load(Ordering::SeqCst) > before,
        "proxy must have intercepted and failed seller delete cache invalidation"
    );
    assert!(
        !ModeratedUser::is_moderated(&seller_id).await?,
        "Neo4j ModeratedUser marker must be removed despite Redis invalidation failure"
    );
    Ok(())
}
