#!/bin/bash
# 手动触发单个处理器（在部署目录或任意目录执行均可）
#
# 用法:
#   ./run_handler.sh                    列出可用处理器
#   ./run_handler.sh <名称>             执行指定处理器
#   ./run_handler.sh info               查询线上镜像 tag 和容器内代码指纹
#
# 名称支持两种写法:
#   模块名:    delete_workflow / split_workflow / migrate_workflow ...
#   类名小写:  deleteworkflowhandler / splitworkflowhandler ...
#
# 注意: 仍会检查 enabled 和 database/databases 配置，未启用或配置错误不会执行。
#
# 核对线上镜像与本地代码是否一致（info 命令即执行以下步骤）:
#   docker inspect -f '{{.Config.Image}}' orderhisclean     # 容器实际使用的镜像 tag
#   docker inspect -f '{{.Image}}' orderhisclean            # 镜像 digest（精确到构建产物）
#   docker exec orderhisclean sh -c 'cd /app && sha256sum src/*.py'   # 容器内各源码文件指纹
# 本地对比:
#   sha256sum src/*.py                                      # 本地文件指纹（需同一份代码）
#   git log -1 --format='%h %s %ad' -- src/split_workflow.py   # 本地该文件最后提交

set -e

case "$1" in
  info|version)
    echo "== 容器使用的镜像 =="
    docker inspect -f 'tag:    {{.Config.Image}}' orderhisclean
    docker inspect -f 'digest: {{.Image}}' orderhisclean
    echo "== 容器内 src/*.py 指纹 =="
    # docker exec 不经过 shell，需显式 sh -c 才能展开通配符
    docker exec orderhisclean sh -c 'cd /app && sha256sum src/*.py'
    exit 0
    ;;
esac

docker exec -i orderhisclean python - "$1" <<'PYEOF'
import sys
for p in ("src", "/app/src"):
    if p not in sys.path:
        sys.path.insert(0, p)

from job_scheduler import _build_handlers, _discover_handlers

target = (sys.argv[1] if len(sys.argv) > 1 else "").strip().lower()
classes = _discover_handlers()

if not target:
    print("可用处理器 (模块名 -> 类名小写):")
    for cls in classes:
        print(f"  {cls.__module__} -> {cls.__name__.lower()}")
    sys.exit(0)

matched = [c for c in classes
           if c.__name__.lower() == target or c.__module__.lower() == target]
if not matched:
    print(f"未找到处理器: {target}")
    sys.exit(1)

handlers = _build_handlers(matched[0])
if not handlers:
    print(f"{matched[0].__name__} 未启用或配置不完整（enabled/database），未执行")
    sys.exit(1)

for handler in handlers:
    print(f"== 执行 {handler.log_label} ==")
    handler.run()
PYEOF
