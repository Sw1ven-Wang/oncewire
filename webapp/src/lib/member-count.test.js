import {memberCount} from './member-count.js';

test.each([['alice', 'bob', 'carol'], ['bob', 'carol'], ['bob', 'bob', 'carol']])(
  'count the viewer once regardless of roster order (%s, %s, %s)', (...ids) => {
    const topic = {subcnt: 2, subscribers: fn => ids.forEach(user => fn({user}))};
    expect(memberCount(topic, 'alice')).toBe(3);
  });

test('use the server total while the roster is loading', () => {
  expect(memberCount({subcnt: 15, subscribers: () => {}}, 'alice')).toBe(15);
});
