import type { Field, Value } from './model'

const collator = new Intl.Collator('zh-CN', { numeric: true })

export function isNumber(field: Field) {
  return /\b(?:u?(?:tiny|small|medium|big)?int(?:eger|\d*)|real|float\d*|double|decimal\d*|numeric|number|money)\b/i.test(
    field.type,
  )
}

type Decimal = { sign: number; magnitude: number; digits: string }

// Compare decimal strings by sign, position of the leading significant digit,
// then significant digits. Never cast the coefficient to a JS number or
// expand exponents into buffers of zeroes.
function decimal(text: string): Decimal | undefined {
  const parts = /^([+-]?)(\d*)(?:\.(\d*))?(?:e([+-]?\d+))?$/i.exec(text.trim())
  if (!parts || (!parts[2] && !parts[3])) return
  const fraction = parts[3] || ''
  const digits = (parts[2] + fraction).replace(/^0+/, '')
  if (!digits) return { sign: 0, magnitude: 0, digits: '' }
  const exponent = Number(parts[4] || 0)
  const magnitude = exponent + (digits.length - fraction.length)
  if (!Number.isSafeInteger(exponent) || !Number.isSafeInteger(magnitude)) return
  let end = digits.length
  while (digits[end - 1] === '0') end--
  return { sign: parts[1] === '-' ? -1 : 1, magnitude, digits: digits.slice(0, end) }
}

function compareDecimal(a: Decimal, b: Decimal) {
  if (a.sign !== b.sign) return a.sign - b.sign
  if (a.magnitude !== b.magnitude) return a.sign * (a.magnitude - b.magnitude)
  return a.digits === b.digits ? 0 : a.sign * (a.digits < b.digits ? -1 : 1)
}

export function sortRows(rows: Value[][], columns: Field[], index: number, direction: number) {
  const field = columns[index]
  if (!field || rows.length < 2) return rows
  const numeric = isNumber(field)
  // Cache one key per row. Mixed values have a fixed order (NULL, number,
  // text) so malformed data cannot make the comparator non-transitive.
  const keyed = rows.map((row) => {
    const value = row[index]
    const text = String(value)
    const number = numeric ? decimal(text) : undefined
    return { row, text, number, group: value == null ? 0 : number ? 1 : 2 }
  })
  keyed.sort((a, b) => {
    if (a.group !== b.group) return direction * (a.group - b.group)
    return (
      direction *
      (a.number && b.number ? compareDecimal(a.number, b.number) : collator.compare(a.text, b.text))
    )
  })
  return keyed.map(({ row }) => row)
}
