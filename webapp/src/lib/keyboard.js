// Give non-native controls the same activation keys as a button. Nested links
// keep their own actions (e.g. the menu inside a contact row).
export function activateButton(event) {
  if (event.target === event.currentTarget && (event.key === 'Enter' || event.key === ' ')) {
    event.preventDefault();
    event.currentTarget.click();
  }
}

export function menuPoint(event) {
  if (event.detail) {
    return {x: event.pageX, y: event.pageY};
  }
  const rect = event.currentTarget.getBoundingClientRect();
  return {x: rect.left, y: rect.bottom};
}
