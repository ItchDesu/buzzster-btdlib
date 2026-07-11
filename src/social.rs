// src/social.rs — conversions between btproto social wire types and the
// btdlib client-facing API types (btdlib.proto). Pure mapping, no logic.

use crate::proto as api;
use btproto::proto as wire;

pub fn actor(a: wire::SocialActor) -> api::Actor {
    api::Actor {
        user_id: a.user_id,
        handle: a.handle,
        display_name: a.display_name,
        bio: a.bio,
        created_at: a.created_at,
        followers_count: a.followers_count,
        following_count: a.following_count,
        posts_count: a.posts_count,
        replies_count: a.replies_count,
        viewer_following: a.viewer_following,
        follows_viewer: a.follows_viewer,
        avatar_url: a.avatar_url,
        banner_url: a.banner_url,
        verified: a.verified,
        online: a.online,
        pinned_post_id: a.pinned_post_id,
        viewer_muted: a.viewer_muted,
        viewer_blocked: a.viewer_blocked,
    }
}

pub fn poll(p: wire::SocialPoll) -> api::Poll {
    api::Poll {
        options: p
            .options
            .into_iter()
            .map(|o| api::PollOption { text: o.text, votes: o.votes })
            .collect(),
        viewer_vote: p.viewer_vote,
        ends_at: p.ends_at,
        total_votes: p.total_votes,
    }
}

pub fn dm_message(m: wire::SocialDmMessage) -> api::DmMessage {
    api::DmMessage {
        message_id: m.message_id,
        sender_id: m.sender_id,
        text: m.text,
        created_at: m.created_at,
        read: m.read,
        mine: m.mine,
    }
}

pub fn conversation(c: wire::SocialConversation) -> api::Conversation {
    api::Conversation {
        peer: c.peer.map(actor),
        last_message: c.last_message.map(dm_message),
        unread_count: c.unread_count,
        updated_at: c.updated_at,
    }
}

pub fn media_item(m: wire::SocialMediaItem) -> api::MediaItem {
    api::MediaItem {
        media_id: m.media_id,
        url: m.url,
        mime: m.mime,
        kind: m.kind,
    }
}

pub fn post(p: wire::SocialPost) -> api::Post {
    api::Post {
        post_id: p.post_id,
        author: p.author.map(actor),
        text: p.text,
        created_at: p.created_at,
        reply_to_post_id: p.reply_to_post_id,
        root_post_id: p.root_post_id,
        like_count: p.like_count,
        repost_count: p.repost_count,
        reply_count: p.reply_count,
        viewer_liked: p.viewer_liked,
        viewer_reposted: p.viewer_reposted,
        reply_to_handle: p.reply_to_handle,
        media: p.media.into_iter().map(media_item).collect(),
        link_preview: p.link_preview.map(link_preview),
        edited: p.edited,
        viewer_bookmarked: p.viewer_bookmarked,
        views: p.views,
        quoted_post: p.quoted_post.map(|q| Box::new(post(*q))),
        poll: p.poll.map(poll),
    }
}

pub fn event(e: wire::SocialEventPush) -> api::UpdateSocialEvent {
    api::UpdateSocialEvent {
        kind: e.kind,
        post: e.post.map(post),
        digest: e.digest.map(|d| api::PostDigest {
            post_id: d.post_id,
            text: d.text,
            like_count: d.like_count,
            repost_count: d.repost_count,
            reply_count: d.reply_count,
            edited: d.edited,
            poll: d.poll.map(poll),
        }),
    }
}

pub fn link_preview(l: wire::SocialLinkPreview) -> api::LinkPreview {
    api::LinkPreview {
        url: l.url,
        title: l.title,
        description: l.description,
        image_url: l.image_url,
        site_name: l.site_name,
    }
}

pub fn feed_item(i: wire::SocialFeedItem) -> api::FeedItem {
    api::FeedItem {
        post: i.post.map(post),
        reposted_by_handle: i.reposted_by_handle,
        sort_at: i.sort_at,
    }
}

pub fn notification(n: wire::SocialNotification) -> api::Notification {
    api::Notification {
        id: n.id,
        kind: n.kind,
        actor: n.actor.map(actor),
        post_id: n.post_id,
        post_text: n.post_text,
        created_at: n.created_at,
        read: n.read,
    }
}

pub fn passkey(p: wire::SocialPasskey) -> api::Passkey {
    api::Passkey {
        credential_id: p.credential_id,
        device_name: p.device_name,
        created_at: p.created_at,
        last_used_at: p.last_used_at,
    }
}
