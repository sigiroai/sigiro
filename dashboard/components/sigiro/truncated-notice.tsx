import { IconAlertTriangle } from "@tabler/icons-react";
import type { ReactNode } from "react";

/** One line above a view built from a result the server cut off. */
export function TruncatedNotice({ children }: { children: ReactNode }) {
  return (
    <div
      role="status"
      data-notice="truncated"
      className="border-warning/40 bg-warning/10 flex shrink-0 items-center gap-2 border-y px-4 py-2 text-sm lg:px-6"
    >
      <IconAlertTriangle className="text-warning size-4 shrink-0" aria-hidden />
      <span className="min-w-0 flex-1">{children}</span>
    </div>
  );
}
