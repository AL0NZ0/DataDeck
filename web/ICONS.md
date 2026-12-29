# DataDeck 引擎图标

`src/EngineMark.tsx` 只内嵌所列图标的 SVG 路径。没有运行时图标服务、远程字体或整包依赖。引擎名和能力仍以 `src/engineCapabilities.json` 为准。新增引擎时请补充独立图形、来源和 `tests/engines.mjs` 的选择验证。

- [SVG Logos](https://github.com/gilbarbara/logos) 通过 `@iconify-json/logos@1.2.21` 提供 `mysql-icon`、`postgresql`、`redis`、`elasticsearch`、`mongodb-icon` 和 `rabbitmq-icon`。
- [Simple Icons](https://github.com/simple-icons/simple-icons) 通过 `@iconify-json/simple-icons@1.2.108` 提供 `sqlite`、`clickhouse`、`apachekafka`、`apachedoris` 和 `apacherocketmq`。

两个图标包均标注 CC0。单色标识和 MongoDB 叶片使用适合浅色背景的填色。产品名和商标属于各自权利人，仅用于识别引擎。
