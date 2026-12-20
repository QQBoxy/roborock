# roborock

LoLin NodeMCU V3（ESP8266）透過 WSS broker 接收掃地機器人的控制指令。PlatformIO 使用 `nodemcuv2` 環境，序列監控速率為 `9600`。

## 本機設定

執行 `cp roborock_config.example.h roborock_config.h`，填入 Wi-Fi、broker 主機名稱、WebSocket 路徑和 Token。主機名稱省略 `wss://`，路徑以 `/` 開頭。每台裝置使用各自的 `BROKER_CLIENT_ID`。本機設定已列入 `.gitignore`，韌體會在 Wi-Fi 連線並完成校時後驗證 broker 的 TLS 憑證。

使用 `pio run` 編譯。未填本機設定時仍可編譯，韌體會停在設定檢查。

## 控制指令

預設訂閱 `cloud-otter` 使用的 `vacuum/control/inTopic`。控制端可發布 `{"topic":"vacuum/control/inTopic","payload":{"action":"toggle"}}`。

| `payload.action` | GPIO | 動作 |
| --- | --- | --- |
| `toggle` | GPIO2（D4） | 按一下啟動／停止鍵 |
| `dock` | GPIO4（D2） | 按一下回充鍵 |

兩個動作皆輸出 500 ms 高電位脈衝，結束後用同一個 topic 和原始 `deliveryId` 回傳 broker ACK。韌體也接受舊版的 `start` 和 `return_to_base`，可放在 `payload.type` 或直接當作 `payload` 字串。
