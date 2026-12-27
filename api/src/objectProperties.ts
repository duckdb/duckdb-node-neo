/*
 * Reading and writing objects keyed by names that come from SQL or from the
 * caller, such as column names and struct entry names. A name can be the same
 * as a property that every object inherits, such as '__proto__' or 'toString'.
 *
 * Objects that are only used for lookups can have a null prototype instead.
 */

/**
 * Sets an own property. Plain assignment to '__proto__' would set the object's
 * prototype, or do nothing.
 */
export function setProperty<T>(
  object: Record<string, T>,
  name: string,
  value: T
) {
  if (name === '__proto__') {
    Object.defineProperty(object, name, {
      value,
      configurable: true,
      enumerable: true,
      writable: true,
    });
  } else {
    object[name] = value;
  }
}

/**
 * Whether the object has the property. Inherited functions don't count, nor
 * does an inherited '__proto__'; other inherited properties do, such as a
 * getter of a class. Throws if `object` is not an object.
 */
export function hasProperty(
  object: Readonly<Record<string, unknown>>,
  name: string
): boolean {
  return (
    name in object &&
    (Object.hasOwn(object, name) ||
      (typeof object[name] !== 'function' && name !== '__proto__'))
  );
}

/** The value of the property, or undefined if `hasProperty` is false for it. */
export function getProperty<T>(
  object: Readonly<Record<string, T>>,
  name: string
): T | undefined {
  // Checks the value first because this is called for each entry written to a
  // STRUCT vector, and the values are not usually functions.
  const value = object[name];
  return (typeof value === 'function' || name === '__proto__') &&
    !Object.hasOwn(object, name)
    ? undefined
    : value;
}
