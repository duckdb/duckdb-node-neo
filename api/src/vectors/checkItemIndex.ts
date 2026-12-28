/**
 * Throws a `RangeError` unless `itemIndex` is one of a vector's `itemCount`
 * rows. Every vector's `setItem` calls this before it writes anything.
 */
export function checkItemIndex(itemIndex: number, itemCount: number) {
  if (
    !Number.isInteger(itemIndex) ||
    itemIndex < 0 ||
    itemIndex >= itemCount
  ) {
    throw new RangeError(
      `item index must be a non-negative integer less than ${itemCount}: ${itemIndex}`
    );
  }
}
