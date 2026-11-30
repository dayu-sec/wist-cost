# ===========================================================================
# wist-cost — 运行镜像（多架构）
#
# 与 `wist-harvest` / `wist-gateway` **同一套做法**：二进制由 release 流水线按平台
# **原生**编译，build context（本目录）按 `amd64/` `arm64/` 提供，Dockerfile 只负责打包。
#
# ⚠ **整个 Dockerfile 不许出现 `RUN`**：它会在目标架构下执行，`linux/arm64` 那一侧
#   只能靠 QEMU 模拟（一次 `apt-get` 就是几分钟，而且没有缓存，每发一个 tag 重付一次）。
#
# 为什么是 distroless **cc**/debian13（与 harvest 同因）：
#   · 二进制是 **glibc 动态链接**（`-unknown-linux-gnu`），alpine 是 musl 更不行；
#   · **必须是 `cc` 而不是 `base`**：Rust 产物动态链接 `libgcc_s.so.1`（panic 展开用），
#     `base` 变体不含它 —— 容器起来就是 127、无限重启；
#   · `cc` 自带 ca-certificates：连 PG 本不需要，但保持与 harvest 一致的基础层，
#     以后加 s3/COS 后端时不必再换镜像。
#   · 代价：镜像里没有 shell。排障用 `wist-cost healthz`（栈里的 healthcheck 就是它）。
# ===========================================================================

FROM gcr.io/distroless/cc-debian13:nonroot

ARG TARGETARCH

LABEL org.opencontainers.image.source="https://github.com/dayu-sec/wist-cost"
LABEL org.opencontainers.image.description="Cost ingestion service (harvest shards -> PostgreSQL)"
LABEL org.opencontainers.image.licenses="Apache-2.0"

# 预编译二进制（build context 按架构提供：amd64/wist-cost、arm64/wist-cost）
COPY --chown=10001:10001 ${TARGETARCH}/wist-cost /usr/local/bin/wist-cost

# 默认运行身份 10001。栈里可以显式 `user:` 覆盖（计算区 field 栈没有共享宿主目录，
# 默认值即适用）；spool 目录归这个用户可写。
USER 10001:10001

# **不 EXPOSE、不内置 HEALTHCHECK**：
#   · `serve` 的 HTTP 入口（容器内 8080）由栈决定要不要出版到宿主，镜像里写死没意义；
#   · 镜像里**没有 shell / curl**，健康检查用二进制自己的 `wist-cost healthz`
#     （需要 `WIST_COST_DATABASE_URL`），因此只能写在栈的 compose 里。
ENTRYPOINT ["wist-cost"]
CMD []
