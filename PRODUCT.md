# Kairos

<!-- impeccable:product-schema 1 -->

## Platform
web

## Stack
已批准方案：原生ES模块与CSS，静态资源随Spring Boot中心打包；Java17/MySQL/Netty。业务应用使用Java Starter。

## Users
运维、开发和业务支持人员，定位订单过期等一次性延迟任务的提交、派发、执行和异常结果。

## Product Purpose
可靠保存和触发一次性延迟任务，提供执行证据、分组授权、恢复与审计。业务Handler仍负责业务事实与幂等。

## Operating Context
桌面后台为主，可在移动浏览器检查状态。高频路径为按业务标识查询任务、打开详情、核实UNKNOWN。

## Capabilities and Constraints
分组/权限/凭证管理；禁止默认管理员密码。真实指标和API，无模拟成功。数据库与迁移仅提供SQL，由用户创建执行。无Redis、Cron、脚本执行。

## Brand Commitments
名称Kairos，界面中文。视觉细节由实现方决定；用户尚未指定品牌色与字体。
