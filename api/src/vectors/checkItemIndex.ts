/**
 * Throws a `RangeError` unless `itemIndex` is one of a vector's `itemCount`
 * rows. Every public vector method that reads or writes one row checks this
 * first, directly or through an entry vector.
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
