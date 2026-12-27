import engineCapabilities from './engineCapabilities.json'
import type { Kind, Source } from './model'

// Picker eligibility only. The API checks permissions and live target identity
// again before preview, approval and execution.
type Feature =
  | 'sql'
  | 'plan'
  | 'replication'
  | 'syncSource'
  | 'syncTarget'
  | 'compare'
  | 'backup'
  | 'change'
  | 'direct'
  | 'commandWrite'
  | 'diagnostics'
const matrix: Record<Kind, { features: readonly string[] }> = engineCapabilities
export function supports(kind: Kind | undefined, feature: Feature) {
  return !!kind && !!matrix[kind]?.features.includes(feature)
}

export function canWrite(s: Source) {
  return s.environment !== 'prod' && (s.demo ? !!s.syncOnly : s.writable)
}

export function canCompareFrom(s: Source) {
  return !s.syncOnly && supports(s.kind, 'compare')
}

export function canCompareTo(src: Source | undefined, dst: Source) {
  return (
    !!src &&
    canCompareFrom(src) &&
    src.id !== dst.id &&
    src.demo === dst.demo &&
    (!dst.demo || !!dst.syncOnly) &&
    supports(dst.kind, 'compare')
  )
}
