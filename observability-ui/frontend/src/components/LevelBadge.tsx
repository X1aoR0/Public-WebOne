export function LevelBadge({ level }: { level: string }) {
  const normalized = level.toLowerCase();
  return <span className={`level-badge level-badge--${normalized}`}>{level || "-"}</span>;
}
