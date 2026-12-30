import { useState } from 'react'
import type { WriteRun } from './sync'

type Entry = Pick<WriteRun, 'id' | 'version' | 'status' | 'review'>
export const pending = (run: Entry) => run.status === 'unknown' && !run.review

// The parent mounts after the first successful snapshot. Never reopen a
// dialog on a poll, or substitute another record for a stale link.
export function useReviewHistory<T extends Entry>(runs: T[], initialId?: string) {
  const unresolved = runs.filter(pending)
  const [review, setReview] = useState(() => unresolved.find((r) => r.id === initialId))
  const [missing] = useState(() => !!initialId && !review)
  const [expanded, setExpanded] = useState<boolean>()
  const open = expanded ?? unresolved.length > 0
  const stale = !!review && !unresolved.some((r) => r.id === review.id && r.version === review.version)
  return { review, setReview, missing, unresolved, open, setExpanded, stale }
}
