/** The queue and the job id of a park ticket (`encodeParkTicket`); `null` for anything else. */
export function decodeParkTicket(ticket: string): { readonly queue: string; readonly jobId: string } | null {
  const split = ticket.indexOf('\n');
  if (split <= 0 || split === ticket.length - 1) {
    return null;
  }
  return { queue: ticket.slice(0, split), jobId: ticket.slice(split + 1) };
}
