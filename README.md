# 河畔牌局 V11 Cloud 中继
仅上传本目录的 server.cjs、package.json 和 render.yaml 到一个新的 GitHub 仓库根目录，不需要上传游戏、Godot 或玩家数据。
在 https://dashboard.render.com 选择 New → Blueprint，连接该仓库，确认使用 Free 方案并部署。若服务名已占用，修改 render.yaml 中的 name 后重试。
或在 New → Web Service 中选择同一仓库，使用 Node，构建命令 npm install --omit=dev，启动命令 npm start，健康检查路径 /health，选 Free。
保持单实例。不要设置 BIND_ADDRESS。Render 分配 PORT，服务默认监听所有网络接口。房间只存在内存中，服务重启即失效。
待状态变为 Live 后打开 https://你的服务名.onrender.com/health，应看到 River 11 relay online。把原始服务网址（去掉 /health）填入 V11 Cloud 的公网联机页面。
本服务使用 /river WebSocket 路径。只适合可信好友间的虚拟筹码游戏。连接采用 WSS，房主负责发牌及结算，中继只转发房间内的操作和各座位单独的视图。
本地开发使用 Node 24，在目录内运行 npm install 后运行 npm start。
