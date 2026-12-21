export const CATEGORIES = [
  'Study & Exam',
  'Career & Skill',
  'Communication & English',
  'Ideas & Technology',
  'Program & Planning',
  'Explore & Fun',
] as const;

export type Category = (typeof CATEGORIES)[number];

export function isCategory(value: unknown): value is Category {
  return typeof value === 'string' && CATEGORIES.includes(value as Category);
}
