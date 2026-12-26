// Group subscriptions can arrive before the owner's own record. Count
// distinct users, including the viewer once. Channels only expose a total.
export function memberCount(topic, viewer) {
  const users = new Set();
  topic.subscribers(sub => {
    if (sub.user && !sub.deleted) {
      users.add(sub.user);
    }
  });
  if (!users.size && topic.subcnt) {
    return topic.subcnt;
  }
  if (viewer && !topic._revoked) {
    users.add(viewer);
  }
  return users.size;
}
