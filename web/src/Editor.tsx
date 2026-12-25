import { useLayoutEffect, useRef, useState } from 'react'
import {
  autocompletion,
  closeBrackets,
  closeBracketsKeymap,
  completionKeymap,
} from '@codemirror/autocomplete'
import { defaultKeymap, history, historyKeymap, indentWithTab } from '@codemirror/commands'
import { MySQL, PostgreSQL, SQLite, StandardSQL, sql } from '@codemirror/lang-sql'
import { bracketMatching, HighlightStyle, syntaxHighlighting } from '@codemirror/language'
import { Compartment, EditorState } from '@codemirror/state'
import {
  EditorView,
  highlightActiveLine,
  highlightActiveLineGutter,
  keymap,
  lineNumbers,
  placeholder,
} from '@codemirror/view'
import { tags } from '@lezer/highlight'
import { engines, Kind, Prefs, Table } from './model'

const colors = HighlightStyle.define([
  { tag: [tags.keyword, tags.operatorKeyword], color: '#7040d2', fontWeight: '550' },
  { tag: [tags.string, tags.special(tags.string)], color: '#09845e' },
  { tag: [tags.number, tags.bool, tags.null], color: '#cf5b11' },
  { tag: [tags.comment, tags.lineComment, tags.blockComment], color: '#8391a5' },
  { tag: [tags.typeName, tags.standard(tags.name), tags.function(tags.variableName)], color: '#1664ca' },
  { tag: tags.operator, color: '#3656a4' },
])
const dialect = new Compartment(),
  wrap = new Compartment()
function language(kind: Kind, tables?: Table[]) {
  if (kind === 'redis') return placeholder('输入 Redis 命令，例如 PING')
  if (kind === 'kafka') return placeholder('输入 Kafka 管理命令，例如 TOPICS')
  if (kind === 'elasticsearch') return placeholder('输入 Elasticsearch 命令，例如 CLUSTER')
  if (kind === 'mongodb')
    return placeholder('输入 MongoDB 只读命令，例如 db.getCollection("orders").find({}).limit(10)')
  if (kind === 'rabbitmq') return placeholder('输入 RabbitMQ 只读命令，例如 LIST QUEUES')
  if (kind === 'rocketmq') return placeholder('输入 RocketMQ 只读命令，例如 TOPICS')
  const schema = Object.fromEntries((tables || []).map((t) => [t.name, t.fields.map((f) => f.name)]))
  return [
    sql({
      dialect:
        kind === 'postgres'
          ? PostgreSQL
          : kind === 'mysql'
            ? MySQL
            : kind === 'clickhouse' || kind === 'doris'
              ? StandardSQL
              : SQLite,
      schema,
      upperCaseKeywords: true,
    }),
    placeholder('输入 SQL，按 Ctrl / ⌘ + Enter 运行'),
  ]
}
export type EditorHandle = { selection: () => string; focus: () => void; insert: (value: string) => void }
interface Props {
  kind: Kind
  value: string
  tables?: Table[]
  prefs: Prefs
  onChange: (v: string) => void
  onRun: () => void
  onFormat: () => void
  onSave: () => void
  handle: React.MutableRefObject<EditorHandle | null>
}
export function Editor(props: Props) {
  const node = useRef<HTMLDivElement>(null)
  const view = useRef<EditorView>()
  const live = useRef(props)
  live.current = props
  const [position, setPosition] = useState([1, 1, 0])
  useLayoutEffect(() => {
    const v = new EditorView({
      parent: node.current!,
      state: EditorState.create({
        doc: props.value,
        extensions: [
          lineNumbers(),
          highlightActiveLine(),
          highlightActiveLineGutter(),
          history(),
          bracketMatching(),
          closeBrackets(),
          autocompletion(),
          syntaxHighlighting(colors),
          dialect.of(language(props.kind, props.tables)),
          wrap.of(props.prefs.wrap ? EditorView.lineWrapping : []),
          EditorView.contentAttributes.of({ 'aria-label': '命令编辑器', spellcheck: 'false' }),
          keymap.of([
            {
              key: 'Mod-Enter',
              run: () => {
                live.current.onRun()
                return true
              },
            },
            {
              key: 'Mod-s',
              run: () => {
                live.current.onSave()
                return true
              },
            },
            {
              key: 'Mod-Shift-f',
              run: () => {
                live.current.onFormat()
                return true
              },
            },
            ...closeBracketsKeymap,
            ...completionKeymap,
            ...historyKeymap,
            ...defaultKeymap,
            indentWithTab,
          ]),
          EditorView.updateListener.of((u) => {
            if (u.docChanged) live.current.onChange(u.state.doc.toString())
            if (u.selectionSet || u.docChanged) {
              const sel = u.state.selection.main,
                line = u.state.doc.lineAt(sel.head)
              setPosition([line.number, sel.head - line.from + 1, sel.to - sel.from])
            }
          }),
        ],
      }),
    })
    view.current = v
    props.handle.current = {
      selection: () => v.state.sliceDoc(v.state.selection.main.from, v.state.selection.main.to),
      focus: () => v.focus(),
      insert: (text: string) => {
        v.dispatch(v.state.replaceSelection(text))
        v.focus()
      },
    }
    return () => {
      v.destroy()
      view.current = undefined
      props.handle.current = null
    }
  }, [])
  useLayoutEffect(() => {
    const v = view.current
    if (v && props.value !== v.state.doc.toString())
      v.dispatch({ changes: { from: 0, to: v.state.doc.length, insert: props.value } })
  }, [props.value])
  useLayoutEffect(() => {
    view.current?.dispatch({
      effects: [
        dialect.reconfigure(language(props.kind, props.tables)),
        wrap.reconfigure(props.prefs.wrap ? EditorView.lineWrapping : []),
      ],
    })
  }, [props.kind, props.tables, props.prefs.wrap])
  return (
    <div className="editor">
      <div className="cm-host" ref={node} style={{ fontSize: props.prefs.font }} />
      <div className="caret-info">
        <span>
          行 {position[0]}，列 {position[1]}
          {position[2] ? ' · 已选择 ' + position[2] + ' 字符' : ''}
        </span>
        <span>UTF-8</span>
        <span>{engines[props.kind]}</span>
      </div>
    </div>
  )
}

export function SQLPreview({
  text,
  kind,
  label = '只读建表 SQL',
}: {
  text: string
  kind: Kind
  label?: string
}) {
  const host = useRef<HTMLDivElement>(null)
  useLayoutEffect(() => {
    const view = new EditorView({
      parent: host.current!,
      doc: text,
      extensions: [
        EditorState.readOnly.of(true),
        EditorView.editable.of(false),
        EditorView.lineWrapping,
        EditorView.contentAttributes.of({ 'aria-label': label, tabindex: '0' }),
        lineNumbers(),
        language(kind),
        syntaxHighlighting(colors),
      ],
    })
    return () => view.destroy()
  }, [text, kind, label])
  return <div ref={host} className="cm-host ddl-sql" />
}
