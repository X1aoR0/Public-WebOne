const SHANGHAI_TIME_ZONE = "Asia/Shanghai";

const dateTimeFormatter = new Intl.DateTimeFormat("zh-CN", {
  timeZone: SHANGHAI_TIME_ZONE,
  year: "numeric",
  month: "2-digit",
  day: "2-digit",
  hour: "2-digit",
  minute: "2-digit",
  second: "2-digit",
  hourCycle: "h23"
});

const dateHourFormatter = new Intl.DateTimeFormat("zh-CN", {
  timeZone: SHANGHAI_TIME_ZONE,
  year: "numeric",
  month: "2-digit",
  day: "2-digit",
  hour: "2-digit",
  minute: "2-digit",
  hourCycle: "h23"
});

const timeFormatter = new Intl.DateTimeFormat("zh-CN", {
  timeZone: SHANGHAI_TIME_ZONE,
  hour: "2-digit",
  minute: "2-digit",
  hourCycle: "h23"
});

export function formatShanghaiDateTime(value?: string): string {
  const date = parseTimestamp(value);
  return date ? formatParts(dateTimeFormatter, date, true) : "-";
}

export function formatShanghaiHour(value?: string): string {
  const date = parseTimestamp(value, true);
  return date ? formatParts(dateHourFormatter, date, false) : "等待小时快照";
}

export function formatShanghaiTime(value?: string): string {
  const date = parseTimestamp(value);
  return date ? formatTimeParts(timeFormatter, date) : "-";
}

function parseTimestamp(value?: string, hourPartition = false): Date | null {
  if (!value) {
    return null;
  }
  const normalized = hourPartition && /^\d{4}-\d{2}-\d{2}T\d{2}$/.test(value)
    ? `${value}:00:00Z`
    : value;
  const date = new Date(normalized);
  return Number.isNaN(date.getTime()) ? null : date;
}

function formatParts(formatter: Intl.DateTimeFormat, date: Date, includeSeconds: boolean): string {
  const parts = Object.fromEntries(
    formatter.formatToParts(date).map((part) => [part.type, part.value])
  );
  const base = `${parts.year}-${parts.month}-${parts.day} ${parts.hour}:${parts.minute}`;
  return includeSeconds ? `${base}:${parts.second}` : base;
}

function formatTimeParts(formatter: Intl.DateTimeFormat, date: Date): string {
  const parts = Object.fromEntries(
    formatter.formatToParts(date).map((part) => [part.type, part.value])
  );
  return `${parts.hour}:${parts.minute}`;
}
