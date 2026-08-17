interface StatCardProps {
  label: string;
  value: string | number;
  tone?: "default" | "warn" | "error";
}

export function StatCard({ label, value, tone = "default" }: StatCardProps) {
  return (
    <section className={`stat-card stat-card--${tone}`}>
      <div className="stat-card__label">{label}</div>
      <div className="stat-card__value">{value}</div>
    </section>
  );
}
