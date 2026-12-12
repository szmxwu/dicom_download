# 193研究滚动缓存与217交付确认

2026-11-08用户批准实施；研究通道已部署并完成无临床来源的真实往返、回收及服务重启验收。原5005共享缓存已在队列和活跃传输均为空时按既有维护授权调整，由原LRU回收旧缓存。

## 范围与容量

长期影像保存在217 HDD，193只保留尚未交付的研究工作集。193 `/srv/research-cohort`和`/srv/research-export`位于同一ZFS `/srv`，与系统池共享空闲，起始约82GiB；不是211本机空间。

root配置的rolling_cache当前仅启用真实CT_YOLO心脏cohort和已撤销的合成验收cohort，研究缓存总上限32GiB、每cohort最多1个未确认病例。既有4个未交付病例作为升级存量保留，不为满足新窗口删数据。缓存统计包含工作目录、发布、暂存与隔离目录；下一例预留3倍单例上限及manifest余量。转换发布的二进制输出也受实际写入上限和空闲线检查，编码器不能通过fileno绕开写入封装。

总批次可远大于缓存，但病例数、单例上限、源/发布/传输累计预算和期限仍受原登记约束，回收不增额或清零。此次真实cohort仍是240次检查，目标200合格患者；不保证原100GiB发布/传输额度足以覆盖所有实际产物。单个超大检查另需分序列协议或扩容，不能自造ID绕过。

## 交付与回收顺序

1. 原5005获取/转换结果保持原调度；193专属工作区复制原ZIP，固定来源强ETag、任务ID和长度，断点恢复。已提交的受保护私有ZIP按原任务/版本/长度复用，即使共享结果URL已过期；未提交partial仍须HEAD/If-Match版本一致。不清理共享源结果/cache。
2. 可信端按实际SHA审核，生成限定格式的研究发布子批；未审核HOLD不回收。
3. 217服务串行下载并校验每个文件SHA，fsync文件/目录后持久记录文件设备/inode/尺寸/mtime/ctime，子批所有文件SUCCEEDED后才可确认。文件身份改变、部分失败或缺证明均不确认。
4. 持证fetch服务先保存确认请求ID，再向既有193:8443发送固定delivered操作，绑定cohort、grant、export和manifest SHA。Agent CLI没有手工确认或强制GC能力。
5. 193账本只接受同证书、同病例发布物的确认；先归档manifest和回收审计，再将专属grant标记DELIVERED，回收该例专属ZIP/解包及发布文件。保留审核、源版本、manifest、确认、累计用量和回收记录。

客户端自动重试同一确认ID；源端按已持久确认幂等收尾，回收中断后可继续。过期/撤销不允许新获取或新确认，已接受的交付确认可以收尾回收。未确认缓存不按时间盲删。回收不等于独立备份，已回收grant不能重新从193下载，应使用217已验收副本。

路径由root配置和不透明ID确定，拒绝符号链接、外部硬链接、非普通文件及不符manifest。不会按客户端路径或任意URL删除；原5005共享目录不在此回收范围。

## 背压与现有批次

WAITING_FOR_DELIVERY是正常滑动窗口，WAITING_FOR_REVIEW需可信端审核。真实容量、共享队列、预算不足仍为NEEDS_RESOURCE_DECISION并报告用户；不静默抢占或删别人的文件。容量暂停后不会继续把整个未提交清单逐一标成失败。

升级时仅将224条从未提交、无源task的旧CAPACITY行恢复为PENDING/背压，保留真实任务/审核和所有累计预算。升级时真实心脏批次为3个REVIEW_REQUIRED、1个CAPACITY、236个PENDING。完成容量修复后，仅恢复该例已有私有manifest的VERIFYING阶段，现为4个REVIEW_REQUIRED、236个PENDING，状态WAITING_FOR_REVIEW；尚无真实病例在217验收，源获取计数5,010,266,718字节保持，没有新PACS提交或伪造审核。

原5005缓存原约146GiB、上限180GiB。已在空闲窗口将.env中的CACHE_MAX_GB设40、CACHE_MIN_FREE_GB设80，保留30分钟年龄保护及原LRU/活动缓存保护。现场缓存约39.96GiB，研究区所在磁盘空闲由73.7增至180.4GiB。研究status新增cache.used_bytes/source_free_bytes/min_free_bytes，217可读取有限数字诊断，无原API权限。

核实该193原5005是wmx UID1001的手工进程，命令为`/opt/ia-runtime/bin/python3.12 -m src.web.app`，不是systemd单元。本轮按原命令、cwd、用户/附加组和环境重启，PID3763609→773531；仅修改两项缓存参数，PACS/AE参数保持。实际队列/连接空闲两次检查，短时拒绝新5005请求以防丢失刚入队任务，设120秒独立恢复保护；健康复测后精确撤下两条临时规则，临时环境文件已清除。未杀活跃下载、未flush防火墙、未手工清空原results/cache，实际回收由原LRU执行。

授权来自用户此前对dicom_download修改/193重启的明确许可及本次同意改造；最初重复确认已纠正。217受限桥/skill仍无业务重启或共享缓存清理权限。原手工进程的开机托管未在本轮改变，整机重启仍是未覆盖项。

## 验证

`python -m pytest test/test_cohort_delivery.py test/test_research_cohorts.py test/test_research_export.py -q`：113通过；最后发布背压窄修复再跑28交付测试通过；完整最终113项通过。覆盖确认身份/子批/摘要、不可重置预算、扩展预留幂等、链接/越界/额外字段拒绝、未确认不删、半途回收恢复、输出写入上限、版本相同的已提交ZIP恢复、客户端失败/文件改变拒绝确认及原下载兼容。

真实合成验收：4文件共6,238字节在217完整SHA通过，确认状态CONFIRMED；193源/发布副本均已回收，审计仍在，source_bytes=6402/published_bytes=6238/transfer_reserved_bytes=1072240保持。真实服务重启后仍ACCEPTED/CONFIRMED，确认无重发副作用；验收父cohort已撤销，不能用于真实病例。

研究组件与原5005空闲维护分别验收，217控制ACK代码SHA保持；没有GPU作业或本机用户源删除。skill三处同步与CHECKSUMS通过，使用者须读取更新版本。真实136新获取、临床逐文件审核、多日断电/整机重启、单盘故障备份未由合成证明；原5005重启后只读PACS连接检测connected，未额外触发C-MOVE。

源代码：cohort_delivery.py、bounded_output.py、cohorts.py、cohort_worker.py、cohort_source.py、cohort_fetch.py、gateway.py、fetch.py、publish.py；现场独立部署在193/217各自`/opt/research-*`包。私有证据、配置方案与备份：211 `~/dicom_rolling_cache_20261108/`及两机`/var/backups/research-rolling-20261108*`。回退不得恢复旧账本或重新授予DELIVERED子批。
