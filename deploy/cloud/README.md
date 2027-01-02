# 单租户网关部署模板

这些文件只用于 Linux 主机部署准备。运行 bash deploy/cloud/validate-templates.sh 做离线静态检查。脚本不会创建卷、启动容器或加载防火墙。示例只监听回环，租户已禁用，全零摘要仅作占位。

1. 为专用非特权用户 velo-gw 配置 Rootless Podman、subuid/subgid、systemd 用户服务及 cgroup v2 的 cpu、memory、pids 委派。示例假定 UID/GID 为 10001。用只含预编译 velod 和 Containerfile.velod 的构建目录制作镜像，预先导入该用户的本地镜像库。用实际镜像摘要替换示例镜像。容器内部和宿主机使用相同 UID。
2. 主机管理员先分配租户独占的 XFS project ID，确认启用 prjquota。运行 bash provision-tenant-volume.sh TENANT xfs PROJECT_ID。无 XFS 时可用 bash provision-tenant-volume.sh TENANT loop，首次建立 2 GiB 稀疏文件。重启后在网关启动前重新挂载并重建 /run 下的私有目录。启用租户前核验限额和挂载，不能将未挂载的目录交给服务。不同环境各自运行一个进程，共用该租户的持久卷。
3. 主机网络管理员为每个租户环境预建独立的 /run/netns/velo-TENANT-ENV，配置路由及仅该服务用户可加入的权限。只在对应网络命名空间内检查并加载 nftables/velod-egress.nft。禁止加载到宿主机默认命名空间。由宿主机定时解析两个官方域名，每次用一笔 nft 事务刷新四个集合，同时同步该命名空间的本地静态域名映射。集合五分钟过期，容器没有任意 DNS 出站权限。未完成网络隔离时保持租户禁用。无网络场景可设置 network_mode 为 none。
4. 配置 /etc/velo/gateway.json，仅保存高熵随机令牌的 SHA-256 小写摘要，私钥文件权限 0600。校验配置后将 systemd/velo-cloud-gateway.service 安装为 velo-gw 的用户单元并启用 linger。TLS 入口按需由四层代理转发，运维端口保持回环。网关按需启动和停止容器。独立的 velo-tenant-velod@.service 只供离线维护时手动启动 Paper，禁止与网关同时管理同一实例。
5. 将 prometheus 模板的两个 YAML 文档分别装入抓取配置和规则文件。观察 /healthz、/readyz 和 /metrics。任何异常退出或强制回收都应先检查审计日志及风险检查点，网关不会重放策略。禁止将凭据放进环境变量或参数。

## 实盘凭据

默认模板只启用无密钥的环境。启用实盘前，先在独立的受信任进程中使用 `seal_credential_envelope` 封装交易代理凭据。签发与读取必须使用相同的租户、环境和密钥标识。主钱包、金库自身的签名密钥均会被拒绝。

- 在租户的 `live_environments` 中列出目标环境，`credential_envelope_ref` 指向顶层 `secrets.envelopes` 下的条目。条目按 `testnet` 和 `mainnet` 分别保存完整密文信封。`secrets.kek_id` 只包含标识。禁止在配置、租户卷或日志中保存明文密钥。
- 离线验证时，独立网关进程从专用标准输入管道接收 32 字节原始 KEK。配置校验模式不读取管道。生产集成使用 `GatewayServer::with_injector` 配合受控的 `KmsKeyProvider` 实现，保管 KEK 的服务负责校验完整附加认证数据。默认服务单元不提供 KEK。
- 实盘容器需要支持 `--preserve-fds=1` 的本地运行时，以及能访问授权查询接口的网关和租户网络。每次唤醒都重新核验代理。授权撤销时应同时停止已有实例。检查 `velo_gateway_secret_injections_total` 的分类计数，授权过期、密文错误需修正后再试。
