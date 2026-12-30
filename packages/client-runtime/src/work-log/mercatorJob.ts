import { readToolResultData } from "@t3tools/shared/toolOutput";

const MERCATOR_JOB_TOOL = /(?:^|[^a-z])(?:create_job|get_job)$/u;
const MAX_MERCATOR_RESULT_BYTES = 512 * 1024;
const MAX_NODE_PREVIEW_CHARS = 300;
const MAX_NODE_INPUT_CHARS = 180;

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function trimmedString(value: unknown): string | undefined {
  if (typeof value !== "string") return undefined;
  const trimmed = value.trim();
  return trimmed.length > 0 ? trimmed : undefined;
}

function truncateInline(text: string, maxChars: number): string {
  const compact = text.replace(/\s+/g, " ").trim();
  if (compact.length <= maxChars) return compact;
  return `${compact.slice(0, maxChars - 1)}…`;
}

function extractNodePreview(value: unknown): string | undefined {
  if (typeof value === "string") return truncateInline(value, MAX_NODE_PREVIEW_CHARS);
  if (isRecord(value)) {
    const direct =
      trimmedString(value.response) ??
      trimmedString(value.text) ??
      trimmedString(value.content) ??
      trimmedString(value.answer);
    if (direct !== undefined) return truncateInline(direct, MAX_NODE_PREVIEW_CHARS);
    if (Array.isArray(value.choices) && isRecord(value.choices[0])) {
      const message = isRecord(value.choices[0].message) ? value.choices[0].message : undefined;
      const content = trimmedString(message?.content);
      if (content !== undefined) return truncateInline(content, MAX_NODE_PREVIEW_CHARS);
    }
  }
  if (value === undefined || value === null) return undefined;
  try {
    return truncateInline(JSON.stringify(value), MAX_NODE_PREVIEW_CHARS);
  } catch {
    return undefined;
  }
}

function formatStatus(status: string): string {
  return status.replaceAll("_", " ").replace(/^[a-z]/u, (char) => char.toUpperCase());
}

function parseNonNegativeAmount(raw: unknown): number | undefined {
  const text = trimmedString(raw);
  if (text === undefined) return undefined;
  const parsed = Number(text);
  return Number.isFinite(parsed) && parsed >= 0 ? parsed : undefined;
}

function formatUsd(raw: unknown): string | undefined {
  const text = trimmedString(raw);
  if (text === undefined) return undefined;
  const parsed = Number(text);
  return Number.isFinite(parsed) && parsed >= 0 ? `$${text}` : undefined;
}

function formatSummedUsd(amount: number): string {
  const fixed = amount.toFixed(6).replace(/\.?0+$/, "");
  return `$${fixed}`;
}

/** Formats a Mercator plan (`plan.nodes`) as a compact per-node list for tool details. */
export function formatMercatorPlanInput(args: unknown): string | null {
  if (!isRecord(args)) return null;
  const plan = isRecord(args.plan) ? args.plan : undefined;
  if (!Array.isArray(plan?.nodes) || plan.nodes.length === 0) return null;

  const parsedNodes: Array<{
    readonly id: string;
    readonly serviceId: string;
    readonly method: string;
    readonly path: string;
    readonly inputPreview: string | undefined;
  }> = [];
  const counts = new Map<string, number>();

  for (const [index, raw] of plan.nodes.entries()) {
    if (!isRecord(raw)) return null;
    const serviceId = trimmedString(raw.serviceId);
    const method = trimmedString(raw.method)?.toUpperCase();
    const path = trimmedString(raw.path);
    if (!serviceId || !method || !path) return null;
    const id = trimmedString(raw.id) ?? `node_${index + 1}`;
    counts.set(serviceId, (counts.get(serviceId) ?? 0) + 1);
    let inputPreview: string | undefined;
    if (raw.input !== undefined) {
      try {
        inputPreview = truncateInline(JSON.stringify(raw.input), MAX_NODE_INPUT_CHARS);
      } catch {
        inputPreview = undefined;
      }
    }
    parsedNodes.push({ id, serviceId, method, path, inputPreview });
  }

  const servicesHeader = [...counts.entries()]
    .map(([serviceId, count]) => (count > 1 ? `${serviceId} ×${count}` : serviceId))
    .join(", ");
  const maxTotal = formatUsd(args.max_total ?? args.approved_total);
  const header = maxTotal ? `${servicesHeader} · up to ${maxTotal}` : servicesHeader;
  const maxIdWidth = Math.min(20, Math.max(...parsedNodes.map((node) => node.id.length)));
  const lines = [header];
  for (const node of parsedNodes) {
    lines.push(`  ${node.id.padEnd(maxIdWidth)}  ${node.serviceId} · ${node.method} ${node.path}`);
    if (node.inputPreview) {
      lines.push(`  ${" ".repeat(maxIdWidth)}  ${node.inputPreview}`);
    }
  }
  return lines.join("\n");
}

/** Formats a Mercator `create_job` or `get_job` response into per-node status, cost, and preview lines. */
export function formatMercatorJobOutput(
  toolName: string | null | undefined,
  output: unknown,
): string | null {
  if (!toolName || !MERCATOR_JOB_TOOL.test(toolName)) return null;
  const data = readToolResultData(output, MAX_MERCATOR_RESULT_BYTES);
  if (!data) return null;
  const job = isRecord(data.job) ? data.job : data;
  const status = trimmedString(job.status);
  if (!status) return null;

  const summary = isRecord(job.summary) ? job.summary : undefined;
  const succeeded = typeof summary?.succeeded === "number" ? summary.succeeded : undefined;
  const failed = typeof summary?.failed === "number" ? summary.failed : undefined;
  const skipped = typeof summary?.skipped === "number" ? summary.skipped : undefined;
  const total =
    succeeded !== undefined && failed !== undefined
      ? succeeded + failed + (skipped ?? 0)
      : undefined;

  const usage = isRecord(job.usage) ? job.usage : undefined;
  const totalCost = formatUsd(usage?.netCharged ?? usage?.charged);

  const headerParts = [formatStatus(status)];
  if (succeeded !== undefined && total !== undefined && total > 0) {
    headerParts.push(`${succeeded} of ${total}`);
  }
  if (totalCost !== undefined) headerParts.push(totalCost);

  const legByNode = new Map<
    string,
    { serviceId?: string; totalAmount: number; hasAmount: boolean }
  >();
  const payments = isRecord(job.payments) ? job.payments : undefined;
  if (Array.isArray(payments?.legs)) {
    for (const leg of payments.legs) {
      if (!isRecord(leg)) continue;
      const nodeId = trimmedString(leg.nodeId);
      if (!nodeId) continue;
      const serviceId = trimmedString(leg.serviceId);
      const amount = parseNonNegativeAmount(leg.amount);
      const existing = legByNode.get(nodeId) ?? { totalAmount: 0, hasAmount: false };
      if (serviceId && !existing.serviceId) existing.serviceId = serviceId;
      if (amount !== undefined) {
        existing.totalAmount += amount;
        existing.hasAmount = true;
      }
      legByNode.set(nodeId, existing);
    }
  }

  const failureByNode = new Map<string, string>();
  const jobErrors: Array<string> = [];
  const topError = trimmedString(job.error);
  if (topError !== undefined) jobErrors.push(truncateInline(topError, MAX_NODE_PREVIEW_CHARS));
  if (Array.isArray(job.failures)) {
    for (const failure of job.failures) {
      if (!isRecord(failure)) continue;
      const nodeId = trimmedString(failure.nodeId ?? failure.id);
      const message = trimmedString(failure.message) ?? trimmedString(failure.error) ?? "Failed";
      if (nodeId) failureByNode.set(nodeId, truncateInline(message, MAX_NODE_PREVIEW_CHARS));
      else jobErrors.push(truncateInline(message, MAX_NODE_PREVIEW_CHARS));
    }
  }

  const resultRecord = isRecord(job.result) ? job.result : undefined;
  const nodeIds = new Set<string>([
    ...(resultRecord ? Object.keys(resultRecord) : []),
    ...failureByNode.keys(),
    ...legByNode.keys(),
  ]);
  if (
    nodeIds.size === 0 &&
    total === undefined &&
    totalCost === undefined &&
    jobErrors.length === 0
  ) {
    return null;
  }

  const lines = [headerParts.join(" · ")];
  for (const err of jobErrors) lines.push(`  ✗ ${err}`);

  const ids = [...nodeIds];
  if (ids.length === 0) return lines.join("\n");

  const maxIdWidth = Math.min(20, Math.max(...ids.map((id) => id.length)));
  for (const nodeId of ids) {
    const leg = legByNode.get(nodeId);
    const error = failureByNode.get(nodeId);
    const hasResult = resultRecord !== undefined && Object.hasOwn(resultRecord, nodeId);
    const marker = error !== undefined ? "✗" : hasResult ? "✓" : "•";
    const costLabel = leg?.hasAmount ? formatSummedUsd(leg.totalAmount) : undefined;
    const meta = [leg?.serviceId, costLabel].filter(Boolean).join(" · ");
    lines.push(
      meta ? `  ${marker} ${nodeId.padEnd(maxIdWidth)}  ${meta}` : `  ${marker} ${nodeId}`,
    );
    const preview = error ?? (hasResult ? extractNodePreview(resultRecord[nodeId]) : undefined);
    if (preview) {
      lines.push(`    ${" ".repeat(maxIdWidth)}  ${preview}`);
    }
  }
  return lines.join("\n");
}
