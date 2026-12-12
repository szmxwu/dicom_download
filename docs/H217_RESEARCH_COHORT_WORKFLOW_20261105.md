# 固定cohort获取、审核、发布与自动接收

研究出口新增固定队列工作流，继续使用193的8443 mTLS入口和217的research-fetch独立身份。217仅提交预先登记的cohort_id；原5005接口、PACS参数、检查号和任意URL均不开放给该客户端。

本轮现场验收仅使用两个确定性合成检查：193生成/审核/发布，217自动接收两个子批、共8个NII/NPZ/PNG/Excel文件，并以research-dev验证摘要、NIfTI体素/仿射和清理后的元数据；父授权撤销后新的manifest读取拒绝。193原5005监听PID前后保持。真实PACS病例、真实像素审核规则、连续多日运行和整机重启不在这次实测覆盖内；没有把转换成功或合成验收当作真实病例授权。

## 受控使用

研究账号无需sudo，也不接触客户端私钥：

```bash
research-fetch cohort_start COHORT_ID
research-fetch cohort_status COHORT_ID
research-fetch cohort_resume COHORT_ID
research-fetch cohort_cancel COHORT_ID
```

CLI只接受固定操作和opaque ID。客户端会持久保存跟随状态，后台约每30秒查看已批准队列并续领600秒的新工作租约；关闭终端或Pi前端不影响服务。完成子批被自动登记并进入原有持久下载队列，沿用Range/If-Match、短租约、累计发送额度和最终SHA检查。

`source_state=COMPLETE`仅指193已完成发布。217顶层`FETCHING`表示尚在下载，只有全部子批成功校验后才显示`ACCEPTED`，不能把源端完成当作本地迁移完成。原有manifest/download/batch/job/wait/resume命令保持。

## 可信管理员登记

仅193的root管理入口能够登记真实病例范围：

```bash
research-cohort-admin register --spec /root/approved-cohort.json
research-cohort-admin status COHORT_ID
research-cohort-admin review COHORT_ID CASE_ID --file /root/sha-bound-review.json
research-cohort-admin approve-wait COHORT_ID CASE_ID
research-cohort-admin approve-wait COHORT_ID all
research-cohort-admin revoke COHORT_ID
```

登记文件通过`cohorts.validate_spec`验证：固定版本、cohort/project、客户端证书SHA256、1–14天绝对时间窗、源/发布/下载累计字节额度、单检查大小、至少24GiB保留空间，以及带独立opaque case_id的固定检查号列表。backend仅synthetic或legacy_http，输出模板仅nifti-v1或npz-v1。实际病例映射只写193私有spec，不出现在公开注册表或客户端状态中；不接受通配检查号、SQL或调用方自定义下载选项。新cohort还须在217 root配置`cohorts`映射中登记对应project；不需重启fetch，最多8个已登记跟随范围。

真实获取通过可信worker调用193固定loopback API；沿用原服务的转换、QC、缓存与队列，不另开C-STORE实例、不改过滤和几何策略。原队列繁忙、容量或预算不足会进入`NEEDS_RESOURCE_DECISION`，不抢占、不删除、不静默排队。管理员选择等待后可批准单检查或整个cohort的有界等待；等待许可不扩大病例、预算或期限，预算耗尽不能用approve-wait解除。

原始ZIP和选定输入仅放在193私有工作区。源ZIP支持同任务/强ETag的断点续传；任务提交或发布结果未知时进入`RECONCILE_REQUIRED`，不盲目再发生产任务。取消只停止该研究队列的新工作与新发布，不取消可能被原服务复用的共享临床任务。原临床任务仍可能自行完成，其结果不会因此自动发布。

## 审核与发布边界

真实病例必须具有逐文件、SHA绑定的像素和质量证据，覆盖与批准检查的关联、转换几何和用途所需的隐私判断。工作区内的source-manifest摘要必须与可信review一致，caller填写approved不能代替193 root提交的复核。缺证据的检查进入HOLD，合格检查仍可按子批继续。

转换/去标签不证明像素没有姓名、烧录文字或可识别外观；当前没有新增OCR、自动面部去识别或自动放行未知来源规则。synthetic backend只生成固定数值夹具，不读取临床文件。

发布复用原research-v1清洗器，NIfTI数值/几何保持，NPZ禁pickle，PNG清除文本/EXIF，Excel按字段白名单重建。每个检查一个不可变export及独立子grant。源传输和解包、发布字节、下载子额度都在父cohort账本内累计，重试和不同请求ID不重置；子下载额度总和不超过父预算。父撤销/到期也会在下载逐块授权中阻止继续发送，已下载副本无法远程撤回。

## 部署与恢复

- 193 root运行`research-cohort-worker.service`，固定代码位于`/opt/research-export/research_export`；病例、账本、复核和输入位于`/srv/research-cohort`，仅root可读。
- `/etc/research-export/cohorts.json`只有公开授权元数据；ingress、status和子grant为不同目录，网关仅能写控制输入，不能改病例映射、预算账本和发布证据。
- worker仅允许loopback网络，调用固定5005地址；出口网关没有新PACS能力。CPU/内存/进程及文件系统受独立systemd限制。
- staging/published/quarantine必须保持同一可写绑定树，以支持原子rename。分别列为systemd ReadWritePaths会产生EXDEV，即使底层属于同一ZFS文件系统；已用现场探针复现并修正。worker启动包含原子rename自检。
- 失败诊断只在193私有工作目录记录异常类型和代码帧，不将临床异常正文发给客户端。已消费控制记录可回收；临床源、部分下载和隔离资料不自动清理。
- 独立安装器为`deploy/research_export/install_cohorts193.py`和`install_cohorts217.py`；先拒绝活动研究传输/下载，再更新研究组件，不重启5005。回退使用各目标`/var/backups/research-*cohort-*`下的包和配置，保留源数据与账本；操作前停止研究服务，不覆盖活动发布和partial。

回归入口：`python3 -m pytest test/ -q`，本轮335 passed、3环境项skipped；18项cohort专项包含TLS、越权、预算、复核、重启未知状态、撤销、源续传和自动下载。完整现场摘要与逐文件SHA在211私有`h217_research_capabilities_20261105/implementation/s2_cohort/`。

## 2026-11-08 双源与真实cohort登记

source_id仅可为dicom193或dicom136：可信worker在193分别调用本机5005或172.17.250.136:5005，研究出口仍为193:8443；217不填写源URL。旧spec保持原字节语义，缺source_id默认193；新增217映射必须带同一source_id。worker systemd只增加136/32，现场两源强ETag/Range已验证，临床服务未重启。

项目先固定筛选后的case_id/accession清单和SHA，再提交project/source/profile/期限/预算/审核申请；通过独立反向投递区交211也只是材料，不自动登记。可信维护者生成cohort_id，以research-cohort-admin register --spec登记193私有spec，在217 root配置cohorts中登记相同project/source，再把无病例明细的回执交~/ops-status/dicom-cohorts。ID需来自该回执，而非USE_EXISTING_CLIENT项目申请或合成历史。

本次CT_YOLO的240检查选单SHA为892ef59d48661865b6b88646d32d55d9c25fb6c3e1c2da30dd378058253f0843，目标200合格患者；已双端登记且未启动。登记回执含7天期限、源256GiB/发布100GiB/传输100GiB/单例8GiB/保留50GiB；传输预算还包括重试预留，发布100GiB不承诺能在同额传输预算内全部交付。193约83GiB空闲，累计上限不等于可用容量；容量/审核暂停应报告，不静默等待或绕行。选单/项目资格和输出metadata字段不可混为一谈；不假定净化Excel保留原PatientID或UID。

验证/部署证据：211私有~/research_exchange_cohort_20261108，工作区docs/H211_BIDIRECTIONAL_DROP_AND_DICOM_SOURCES_20261108.md。

## 2026-11-08滚动研究缓存

新增持证客户端的交付确认及root限定专属回收，原共享源/cache、累计额度及审核保持；真实配置、状态解释和已验证/未覆盖范围见[滚动缓存说明](H217_ROLLING_CACHE_20261108.md)。
