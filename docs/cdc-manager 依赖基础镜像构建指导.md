# cdc-manager 依赖基础镜像构建指导

> **部署对象**　本文针对原 cdc-manager 系列及其配套资源。部署 StarHub 时请分别核对 star-hub-manager / star-hub-front 镜像、区域时区、服务名、DAG 配置桶与执行身份，见[组件权限](./组件对接与账号权限配置指导.md)。共享 Kafka 组件可按对应章节复用。

适用于构建机反复打包 cdc-manager、pip 下载或依赖解析耗时较长的情况。推荐流程为：**先构建并验收依赖镜像，再用它打业务镜像**。这里只改变镜像制作，不改变 EKS/Kite 的 Service、ConfigMap、Secret、单副本/单进程要求。

## 1. 两类镜像与构建文件

| 镜像 | 内容 | 何时重建 |
| --- | --- | --- |
| `cdc-manager-deps` | Python 3.11 Debian slim、requirements.txt 安装结果、实际依赖版本清单 | requirements.txt、Python 基础镜像、CPU 架构变化，或依赖/系统安全修复 |
| `cdc-manager` | 依赖镜像 + app/run.py/sql/scripts，最终 UID/GID 10001 | 应用代码变化 |

- 默认入口：[../cdc-manager/Dockerfile](../cdc-manager/Dockerfile)。
- EKS 入口：[eks/cdc-manager.Dockerfile](eks/cdc-manager.Dockerfile)。两者都提供 `dependencies` 和 `runtime` 阶段。
- 原命令 `docker build -t cdc-manager:local ./cdc-manager` 仍然支持，默认自动构建依赖阶段；独立复用时按下面的两步命令操作。
- **服务器必须先拿到本次更新的 Dockerfile**。旧压缩包仅删除 syntax 首行，并不会增加依赖镜像功能；旧文件传入新参数也不能达到本文效果。
- 保持 BuildKit 开启。指定外部 `DEPENDENCIES_IMAGE` 后，BuildKit 不执行未被引用的本地依赖阶段；旧 legacy builder 不适合此流程。

截图里的 `pip is looking at multiple versions` 说明还存在解析回溯，不能只归因于带宽。依赖镜像把下载/解析开销移到一次性准备阶段；**首次依赖构建仍可能较慢**。

## 2. 准备变量（Linux / Bash 构建机）

以下命令在**源码仓库根目录**执行，目录中应存在 `cdc-manager/requirements.txt` 和更新后的 Dockerfile；不要在 cdc-manager 子目录执行。各步骤在同一终端运行。

```bash
# 国内构建机示例；生产优先使用审批后的私库 digest 和内部 pip 源。
PYTHON_BASE='m.daocloud.io/docker.io/library/python:3.11-slim-bookworm'
PIP_INDEX_URL='https://pypi.tuna.tsinghua.edu.cn/simple'
TARGET_PLATFORM='linux/amd64'
BUILD_CONTEXT="$PWD/cdc-manager"
MANAGER_DOCKERFILE="$BUILD_CONTEXT/Dockerfile"

# requirements.txt 必须为普通 UTF-8 文本，而非被安全软件加密的文件。
REQUIREMENTS_SHA=$(sha256sum "$BUILD_CONTEXT/requirements.txt" | cut -d ' ' -f 1)
BUILD_ID=$(date -u +%Y%m%d%H%M%S)
DEPS_TAG="py311-amd64-req-$REQUIREMENTS_SHA-$BUILD_ID"
DEPS_IMAGE="cdc-manager-deps:$DEPS_TAG"
APP_IMAGE="cdc-manager:1.0.0-$BUILD_ID"

# 每步失败则停止后续操作；不设置交互式 shell 的全局 set -e。
test -n "$REQUIREMENTS_SHA" && test -f "$MANAGER_DOCKERFILE" || { echo '检查源码路径和 requirements.txt'; false; }
```

变量中的国内源不是可用性保证；以构建机实际访问、平台审批为准，不关闭 TLS 校验、不硬编码 Docker Hub IP。pip 源参数仅用于公开软件源，**不要在 ARG 中传带账号/密码/Token 的 URL**；私有源认证交给受控 CI 的构建 Secret。

本例目标为 **Linux amd64 + Python 3.11 + Debian slim**，与当前 EKS 构建基线一致。若节点是 Graviton/arm64，需改为 `linux/arm64`、修改标签并重新构建/验收，不能混用 amd64 依赖镜像。构建/验收机应支持目标架构；跨架构构建和上述 `docker run` 验收需要平台配置相应的仿真环境。未指定 `PYTHON_BASE` 时 Dockerfile 默认仍是 `python:3.11-slim`。

## 3. 首次准备：构建依赖基础镜像

只构建 `dependencies` 阶段，不复制业务代码，也不创建应用用户：

```bash
docker pull --platform "$TARGET_PLATFORM" "$PYTHON_BASE" &&
docker build --progress=plain --platform "$TARGET_PLATFORM" \
  --target dependencies \
  --build-arg "PYTHON_BASE=$PYTHON_BASE" \
  --build-arg "PIP_INDEX_URL=$PIP_INDEX_URL" \
  -f "$MANAGER_DOCKERFILE" \
  -t "$DEPS_IMAGE" "$BUILD_CONTEXT" &&
docker run --rm --network none --entrypoint python "$DEPS_IMAGE" -m pip check &&
docker run --rm --network none --entrypoint python "$DEPS_IMAGE" \
  -c 'import fastapi, confluent_kafka, pymysql, oss2, cryptography, sqlalchemy, httpx; import alibabacloud_dataphin_public20230630; print("dependency imports ok")'
```

**确认以上整组命令成功后再继续。** Dockerfile 的依赖阶段执行 pip install、pip check，并保存：

- `/opt/cdc-manager-deps/requirements.txt`：本次依赖输入清单。
- `/opt/cdc-manager-deps/resolved-requirements.txt`：`pip freeze --all` 的实际安装版本（含传递依赖和基础环境中的工具）。

导出实际版本供发布记录与后续锁定评审，记录依赖镜像 ID：

```bash
docker run --rm --network none --entrypoint cat "$DEPS_IMAGE" \
  /opt/cdc-manager-deps/resolved-requirements.txt > "cdc-manager-deps-$DEPS_TAG.resolved.txt" &&
docker image inspect "$DEPS_IMAGE" --format 'ID={{.Id}} OS={{.Os}} Arch={{.Architecture}}'
```

当前 requirements.txt 使用 `>=`，不是完整锁文件；相同清单再次重建可能解析出不同版本。依赖镜像复用固定的是**已构建产物**，不是让首次解析天然可复现。正式发布记录输入 hash、Python base digest、解析清单、扫描结果及依赖镜像 digest；不要未经测试就随意固定截图中的 aiohttp 等单个传递依赖。

## 4. 日常打包：复用依赖镜像

```bash
# 同一构建机：DEPS_IMAGE 为第3节已经成功构建并验收的镜像。
# 新开终端时显式设置已有镜像的完整名称，不能仅生成新标签后跳过依赖构建。
docker build --progress=plain --platform "$TARGET_PLATFORM" \
  --build-arg "DEPENDENCIES_IMAGE=$DEPS_IMAGE" \
  -f "$MANAGER_DOCKERFILE" \
  -t "$APP_IMAGE" "$BUILD_CONTEXT" &&
docker run --rm --network none --entrypoint python "$APP_IMAGE" -m pip check &&
docker run --rm --network none --entrypoint python "$APP_IMAGE" \
  -c 'import fastapi, confluent_kafka, pymysql, oss2; from app.config import Settings; print("application imports ok")'
```

这一步**不执行 pip install、不访问 pip 源**，而是校验依赖输入、复制应用、compileall、创建 UID/GID 10001 并生成业务镜像。命令没有 `--no-cache`，可继续复用正常层缓存。

Dockerfile 会比较本次 requirements.txt 与依赖镜像保存的清单；Windows CRLF / Linux LF 和 UTF-8 BOM 差异被规范化。其他清单变化（含注释或空格）会保守地拒绝旧依赖镜像：

```text
requirements.txt changed: rebuild the dependencies image before packaging
```

出现该错误就重新执行第2～3节，再使用新依赖镜像，不要绕过校验。

**“不下载 pip 依赖”不等于“整个构建完全无网络”。** 外部依赖镜像未缓存时仍要拉取镜像层，BuildKit 也可能查询仓库元数据；需要离线交付时提前在目标 builder 导入镜像，并由平台验证离线构建方式。容器仍需运行时网络访问数据库/Kafka，`--network none` 仅用于上述导入/依赖检查，不是生产运行参数。

## 5. 发布依赖镜像到 ECR，跨构建机复用

同机验证可以先用本地标签；共享给其他构建机/CI 时，把依赖镜像独立上传到已创建且获批的 ECR 仓库。下面两个仓库路径为示例，按实际配置替换：

```bash
ECR_REGION='us-east-1'
ECR='590183969241.dkr.ecr.us-east-1.amazonaws.com'
DEPS_REPOSITORY='rootdata/cdc-manager-deps'
APP_REPOSITORY='rootdata/cdc-manager'
DEPS_REMOTE="$ECR/$DEPS_REPOSITORY:$DEPS_TAG"

# 本段依赖同一终端中第2～3节的 DEPS_IMAGE/DEPS_TAG。
# 先由平台创建两个 ECR 仓库并授予最小权限；不要提交访问密钥。
aws ecr get-login-password --region "$ECR_REGION" | \
  docker login --username AWS --password-stdin "$ECR"
```

确认登录成功后发布，并读取依赖 digest：

```bash
docker tag "$DEPS_IMAGE" "$DEPS_REMOTE" && docker push "$DEPS_REMOTE" &&
DEPS_DIGEST=$(aws ecr describe-images --region "$ECR_REGION" \
  --repository-name "$DEPS_REPOSITORY" --image-ids imageTag="$DEPS_TAG" \
  --query 'imageDetails[0].imageDigest' --output text) &&
case "$DEPS_DIGEST" in
  sha256:*) DEPENDENCIES_IMAGE="$ECR/$DEPS_REPOSITORY@$DEPS_DIGEST" ;;
  *) echo '未取得有效依赖镜像 digest，停止打包'; false ;;
esac
```

确认 digest 有效、镜像扫描与导入检查通过后，构建并发布业务镜像：

```bash
# 首次应用发布和以后代码发布：显式使用已审批的依赖 digest。
APP_REMOTE="$ECR/$APP_REPOSITORY:1.0.0-$BUILD_ID"
docker build --progress=plain --platform "$TARGET_PLATFORM" \
  --build-arg "DEPENDENCIES_IMAGE=$DEPENDENCIES_IMAGE" \
  -f "$MANAGER_DOCKERFILE" -t "$APP_REMOTE" "$BUILD_CONTEXT" &&
docker run --rm --network none --entrypoint python "$APP_REMOTE" -m pip check &&
docker run --rm --network none --entrypoint python "$APP_REMOTE" \
  -c 'import fastapi, confluent_kafka, pymysql, oss2; from app.config import Settings; print("application imports ok")' &&
docker push "$APP_REMOTE"
```

- 在 EKS 组件文档中使用 `docs/eks/cdc-manager.Dockerfile` 时，只需在第2节将 `MANAGER_DOCKERFILE="$PWD/docs/eks/cdc-manager.Dockerfile"`；上下文仍为 `"$PWD/cdc-manager"`，其专用 dockerignore 白名单不变。
- Kite 部署时的 `CDC_MANAGER_IMAGE` 填**最终业务镜像**地址/digest，不是 `cdc-manager-deps`。依赖镜像不启动服务，不单独部署，也不需要 Kubernetes YAML。
- 日常代码变更复用审批后的 `DEPENDENCIES_IMAGE`，使用新的应用发布标签。不要覆盖旧依赖/业务标签，方便回退与审计。
- ECR 的鉴权、扫描、缓存/镜像清理和保存周期由平台管理；buildx 的独立 builder 可能看不到 Docker Engine 的本地镜像，使用 ECR digest 能避免误以为本地标签可共享。

## 6. 重建与故障定位

| 现象/变更 | 操作 |
| --- | --- |
| 只修改 app/run.py/sql/scripts | 直接执行第4节或第5节业务构建，复用已有依赖镜像 |
| requirements.txt 变化或旧镜像校验失败 | 重建依赖镜像，pip check、导入测试与扫描后再发布业务镜像 |
| Python base、架构变化或依赖安全更新 | 即使 requirements hash 不变也重建依赖镜像，使用唯一标签/digest，并回归业务 |
| 依赖镜像准备阶段仍然很慢 | 核对实际 pip 源、网络与解析回溯；将验证过的完整版本锁定纳入单独评审，不跳过依赖解析或使用 --no-deps 强行安装 |
| 业务构建又出现 pip install | 核对是否使用更新的 Dockerfile、传入 DEPENDENCIES_IMAGE、开启 BuildKit；未指定参数会回到默认自动构建流程 |
| 找不到依赖镜像/拉取失败 | 核对本地 builder 镜像可见性，或使用已登录可拉取的 ECR digest；检查网络/权限，不关闭 TLS |

**安全更新不要只换镜像标签。** 如果输入清单未变，普通重建可能仍命中旧安装层。先使用已修复且获批的 Python base digest，再为依赖镜像生成新标签，并仅对依赖准备执行下面的强制刷新；验收、扫描后再更新业务镜像引用：

```bash
# 已设置 PYTHON_BASE（获批修复版本）、PIP_INDEX_URL、TARGET_PLATFORM、MANAGER_DOCKERFILE、BUILD_CONTEXT。
# 此处 DEPS_IMAGE 必须是新且唯一的依赖发布标签。
docker build --progress=plain --pull --no-cache --platform "$TARGET_PLATFORM" \
  --target dependencies \
  --build-arg "PYTHON_BASE=$PYTHON_BASE" \
  --build-arg "PIP_INDEX_URL=$PIP_INDEX_URL" \
  -f "$MANAGER_DOCKERFILE" -t "$DEPS_IMAGE" "$BUILD_CONTEXT"
```

如果已锁定某个有漏洞的包版本，需要先审批更新清单；`--no-cache` 不会自动突破版本约束。日常只改业务代码时不要加这些强制刷新参数。

**上线前仍需业务验收。** pip check 只验证依赖声明兼容，导入测试不证明数据库/Kafka/Dataphin 等集成功能正常。依赖镜像是供应链产物，需要扫描、定期补丁和可追溯来源；不要无限期复用有漏洞的旧基础镜像。

## 7. 参考依据

- [Docker 多阶段构建与 BuildKit 跳过未引用阶段](https://docs.docker.com/build/building/multi-stage/)。
- [pip 依赖解析与回溯说明](https://pip.pypa.io/en/stable/topics/dependency-resolution/)。
- [pip check：检查已安装依赖是否兼容](https://pip.pypa.io/en/stable/cli/pip_check/)。
- [清华 PyPI 镜像配置说明](https://mirrors.tuna.tsinghua.edu.cn/help/pypi/)。
