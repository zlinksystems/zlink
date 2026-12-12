const preparationErrors = new WeakSet<Error>();

/** Marks Framework preparation failures without replacing their public error. */
export function creationPreparationError(cause: unknown): Error {
  const error = cause instanceof Error ? cause : new Error(String(cause), { cause });
  preparationErrors.add(error);
  return error;
}

export function isCreationPreparationError(error: unknown): boolean {
  return error instanceof Error && preparationErrors.has(error);
}
