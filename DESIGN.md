---
name: Kairos
description: 中文一次性延迟任务运维工作区
colors:
  canvas: "#f4f6f6"
  surface: "#fff"
  ink: "#182b2b"
  muted: "#546969"
  line: "#dce4e3"
  accent: "#087f70"
  accent-soft: "#e9f5f1"
  danger: "#b42332"
  warning: "#916100"
  accent-hover: "#056457"
  quiet-hover: "#edf3f1"
  field-line: "#b9c9c5"
  good-bg: "#e8f5ee"
  good-ink: "#166542"
  warn-bg: "#fff3d7"
  warn-ink: "#855b00"
  bad-bg: "#fcebec"
  bad-ink: "#a31c2b"
  live-bg: "#e8f0fa"
  live-ink: "#245f9b"
typography:
  headline:
    fontFamily: "-apple-system, BlinkMacSystemFont, \"PingFang SC\", \"Microsoft YaHei\", sans-serif"
    fontSize: "27px"
    fontWeight: 650
    letterSpacing: "-.025em"
  title:
    fontFamily: "-apple-system, BlinkMacSystemFont, \"PingFang SC\", \"Microsoft YaHei\", sans-serif"
    fontSize: "19px"
    fontWeight: 650
  body:
    fontFamily: "-apple-system, BlinkMacSystemFont, \"PingFang SC\", \"Microsoft YaHei\", sans-serif"
    fontSize: "14px"
    lineHeight: 1.55
  label:
    fontFamily: "-apple-system, BlinkMacSystemFont, \"PingFang SC\", \"Microsoft YaHei\", sans-serif"
    fontSize: "11px"
    fontWeight: 500
  mono:
    fontFamily: "ui-monospace, SFMono-Regular, Consolas, monospace"
    fontSize: "12px"
rounded:
  chip: "4px"
  control: "6px"
  container: "8px"
  dialog: "10px"
spacing:
  inline: "8px"
  actions: "10px"
  field: "16px"
  container: "24px"
components:
  button-primary:
    backgroundColor: "{colors.accent}"
    textColor: "{colors.surface}"
    rounded: "{rounded.control}"
    padding: "9px 16px"
  button-quiet:
    backgroundColor: "{colors.surface}"
    textColor: "{colors.ink}"
    rounded: "{rounded.control}"
    padding: "9px 16px"
  button-danger:
    backgroundColor: "{colors.danger}"
    textColor: "{colors.surface}"
    rounded: "{rounded.control}"
    padding: "9px 16px"
  field:
    backgroundColor: "{colors.surface}"
    textColor: "{colors.ink}"
    rounded: "{rounded.control}"
    padding: "9px 11px"
  status-chip:
    rounded: "{rounded.chip}"
    padding: "3px 8px"
  container:
    backgroundColor: "{colors.surface}"
    rounded: "{rounded.container}"
---

# Design System: Kairos

## Overview

**Creative North Star: "有据可查的操作台"**

面向日间桌面排查的中文操作台。浅灰画布承托白色工作区，深墨色文字提供阅读骨架，克制的青绿色标记动作、链接与导航选择。密集表格与执行证据优先，移动端用于检查状态。

以当前原生 HTML、CSS 与 ES 模块实现为视觉依据；这是已实现系统的记录。页面依靠边框、间距与字号建立层级，不以插画或装饰性指标承担信息。

**Key Characteristics:**
- 中文操作文案与紧凑的信息密度。
- 浅灰画布、白色平面与少量青绿强调。
- 表格、键值详情与事件记录共享清晰边界。
- 桌面固定侧栏，移动端滑入导航。

## Colors

青绿为操作强调，冷灰为结构，语义颜色仅帮助识别状态；数值以 frontmatter 为准。

### Primary
- **操作青绿（accent）**：主要按钮、链接、输入焦点与侧栏状态点。
- **淡青绿（accent-soft）**：当前导航背景；更深的 accent-hover 表示按钮悬停。

### Neutral
- **浅灰画布（canvas）与白色工作面（surface）**：区分应用背景和内容。
- **深墨文字（ink）、灰绿次要文字（muted）、浅灰分隔（line）**：标题、辅助信息和容器边界。
- **状态语义**：good 为成功或有效，warn 为待核实或停止接收，bad 为失败或撤销，live 为执行中或派发中。普通等待、重试与取消使用中性徽标。notice 使用暖黄色提示业务核实；danger 用于错误与危险按钮样式。

## Typography

系统中文字体栈用于全部界面正文；无外部字体。等宽栈用于 ID、时间和 JSON，并启用等宽数字。

- **Headline**：页面标题；移动端缩至 24px。
- **Title**：区块标题；三级标题为 15px。
- **Body**：默认正文；表格单元格为 13px，辅助文字为 12px。
- **Label**：表头、筛选标签、详情字段名与徽标。
- **Mono**：机器标识与技术证据；摘要数字为 30px、550 字重、1.25 行高。

段落最大宽度为 72ch。品牌字标为 28px、700 字重；登录侧文案为 38px、1.4 行高。

## Layout

桌面侧栏固定宽 218px；主区相应左移，顶部栏高 65px。工作区最大宽 1800px，默认内边距 32px 36px 56px。筛选栏可换行，直接连接表格容器；两者不吸顶。表格不换行，容器负责横向滚动；单元格默认内边距 14px 18px，行高随内容变化。

概览摘要为六等列；详情为三列，列与行间距分别为 28px 与 22px；事件记录按时间、类型、说明三列排列。1100px 以下减少外边距，详情变为两列。760px 以下隐藏侧栏并由菜单按钮滑入，主区取消左边距；摘要变为两列，详情与事件变为单列。移动工作区内边距 24px 16px；表格单元格缩为 12px 14px。登录页桌面双栏，移动端隐藏右侧说明。

## Elevation & Depth

常规表格、摘要与详情均为平面白底加细边框。阴影仅用于覆盖层：弹窗为 `0 16px 60px #182b2b26`，提示条为 `0 6px 24px #102c2326`，移动展开侧栏为 `12px 0 40px #182b2b20`。弹窗背景遮罩为 `#142d284d`。

## Shapes

容器使用柔和圆角，控件更紧凑，徽标更方正；对应尺度见 frontmatter。弹窗圆角略大。边框通常为 1px；无装饰性渐变。状态点为圆形，登录页有简短 CSS 时间线图形。

## Components

### Buttons

实心青绿为主要动作，白底描边为安静动作；紧凑版本内边距为 5px 10px、字号 12px。链接式按钮无背景与内边距。危险按钮样式存在，但当前业务处理多使用带具体动词的普通确认按钮。悬停通过底色变化表达，过渡为 .16s ease-out；禁用态透明度 .55、等待指针。键盘焦点为 2px 青绿外环，外偏移 3px。

### Inputs / Fields

白底、灰绿边框，标签在上方，间距 6px；聚焦边框变青绿。文本域最小高 100px，可纵向调整。错误以红色文字和 alert 展示；当前没有单独的字段错误外框样式。

### Navigation

侧栏按分区垂直排列，链接间隔 4px、内边距 10px 14px。默认灰绿文字，悬停浅灰背景，当前项淡青绿背景与深青绿文字。移动菜单按钮切换侧栏开合；路由切换会关闭侧栏。

### Chips

状态徽标为紧凑文字色块，不作为筛选按钮。状态名必须可读，不能只靠颜色判断；语义配色见 Colors。

### Cards / Containers

表格、摘要、键值详情、JSON 与事件列表共用白底细边框。详情内边距 24px，JSON 为 22px 且最大高 440px、可滚动。空态居中，内边距 64px 24px。列表筛选栏与表格拼接为一个完整边界。

### Dialogs and Feedback

原生 dialog 最大宽 600px，距窄屏边缘至少 16px，最大高 90vh、内边距 24px。页脚分隔线下为取消和明确操作按钮；提交中禁用按钮，接口错误留在弹窗内。取消、核实、重建任务与撤销凭证等操作收集原因或依据。凭证明文仅在专用弹窗展示一次。底部居中提示条以 status 宣告，4 秒后隐藏。

### Task Evidence

详情按键值信息、业务 JSON、执行尝试表格、事件时间线排列。UNKNOWN 显示暖色核实提示与核实动作；迟到证据使用原生 details 展开。列表使用游标上一页/下一页，每页请求 20 条。加载使用 aria-busy 与文字，失败提供重新加载，权限按账号与后端响应处理。跳转工作区链接和全局焦点样式支持键盘操作；减少动态偏好会关闭过渡。

## Do's and Don'ts

### Do:
- Do 保持动作青绿、状态文字与色块同时表达含义。
- Do 为 ID、时间、JSON 与计数使用等宽字体或等宽数字。
- Do 以真实 API 响应展示记录、加载与失败；保留权限控制。
- Do 在窄屏让表格容器横向滚动，并将详情与事件排列为单列。

### Don't:
- Don't 将表格行写成固定高度：行高由内容与内边距决定。
- Don't 将筛选栏或表头描述为吸顶：当前实现没有 sticky 定位。
- Don't 将所有圆角统一为 8px；控件、徽标和弹窗有各自尺度。
- Don't 将执行中蓝色当成第二品牌色，或用成功提示替代服务端结果。
