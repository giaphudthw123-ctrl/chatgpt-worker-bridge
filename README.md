# ChatGPT Worker Bridge

CWB cung cấp Local API và CLI để Codex gửi yêu cầu độc lập, theo dõi tiến độ và nhận kết quả theo từng ID. Codex quyết định cách chia việc, đọc kết quả và tích hợp thay đổi. Server mặc định dùng **Mock Adapter** để kiểm thử. Chọn **Manual Adapter** để bàn giao prompt và file qua ChatGPT App/Web với thao tác của người dùng. Mức tiết kiệm quota Codex trong công việc thực tế vẫn chưa được đo.

## Khả năng kết nối ChatGPT App/Web

- OpenAI công bố cách kết nối plugin/MCP với ChatGPT Web. Người dùng mở hội thoại, chọn plugin, gửi yêu cầu, rồi ChatGPT gọi công cụ của server. Cơ chế này có thể hỗ trợ một luồng bàn giao do người dùng khởi tạo. Tài liệu chưa mô tả cách gọi từ Codex để tạo hoặc tiếp tục hội thoại người dùng, gửi prompt nền, lấy SSE phản hồi, hủy tác vụ hay tải file do ChatGPT tạo. SSE trong tài liệu là transport của MCP. [Hướng dẫn kết nối và kiểm thử plugin](https://developers.openai.com/plugins/deploy/connect-chatgpt) · [Custom MCP server](https://developers.openai.com/api/docs/guides/custom-mcp-server)
- ChatGPT Classic trên macOS có Work with Apps và phím tắt mở chat. Bản Windows có cửa sổ đồng hành để gửi câu hỏi, tải file và mở chat mới. Tài liệu mô tả thao tác qua giao diện người dùng. [macOS](https://help.openai.com/en/articles/10119604-work-with-apps-on-macos) · [Windows](https://help.openai.com/en/articles/9982051-using-the-chatgpt-windows-app)
- Các dự án điều khiển browser bên dưới là tích hợp bên thứ ba. Điều khoản sử dụng công khai của OpenAI hạn chế việc tự động trích xuất dữ liệu hoặc đầu ra và vượt giới hạn. CWB hỗ trợ bàn giao thủ công vì các nguồn đã kiểm tra chưa cho thấy phương thức tự động chính thức phù hợp với CWB. [Điều khoản OpenAI](https://openai.com/policies/row-terms-of-use/)

### Các dự án GitHub cùng ý tưởng

| Repo | Điểm giống CWB | Cách kết nối và phạm vi |
| --- | --- | --- |
| [anightmonarch/codex-bridge-chatgpt](https://github.com/anightmonarch/codex-bridge-chatgpt) | Codex chuyển reasoning sang ChatGPT Web, rồi tự sửa và chạy test | Skill điều khiển trình duyệt trong Codex và sao chép kết quả qua giao diện. Repo tự ghi là thử nghiệm, không chính thức. |
| [Goudu666/chatgpt-web-mcp](https://github.com/Goudu666/chatgpt-web-mcp) | Gửi prompt, tạo/mở lại chat, tải file đầu vào và chọn model | MCP điều khiển browser, tuần tự hóa thao tác giữa các tiến trình và có thể dùng endpoint nội bộ để đọc lịch sử. |
| [Zhenyu98/codex-chatgpt-bridge](https://github.com/Zhenyu98/codex-chatgpt-bridge) | Cùng mục tiêu chuyển việc reasoning sang ChatGPT để giảm tải Codex | Dựa vào DevSpace để ChatGPT gọi công cụ local qua MCP. Repo bổ sung skill điều phối và script PowerShell. |
| [yuyou-dev/ChatGPT-Bridge](https://github.com/yuyou-dev/ChatGPT-Bridge) | Dùng ChatGPT Web và lấy artifact về dự án local | Plugin Codex dùng trình duyệt tích hợp. Trọng tâm là tạo ảnh và xuất ảnh gốc. |

CWB lấy ý tưởng gói prompt và context có ID từ [Context Packet của anightmonarch/codex-bridge-chatgpt](https://github.com/anightmonarch/codex-bridge-chatgpt/blob/56e36c2feeb6705376c1d1dc50dbec52ea43d4f4/skills/codex-bridge-chatgpt/references/context-packet.md). Bản sao Git cục bộ tại `scratch/codex-bridge-chatgpt` dùng để đối chiếu. Khả năng hoạt động của các bridge bên thứ ba với tài khoản thực tế chưa được kiểm chứng.

## Chạy trên máy local

Cần Python 3.12 trở lên. Chạy lệnh cài đặt bên trong virtual environment.

```sh
python -m pip install -e '.[test]'
cwb serve
```

Server mặc định lắng nghe tại `http://127.0.0.1:8765`. Chạy `cwb serve --port 9000` để đổi cổng, rồi đặt `CWB_URL=http://127.0.0.1:9000` cho CLI. OpenAPI có tại đường dẫn `/docs`. `cwb doctor` báo provider, model và khả năng nhận file.

Trong terminal khác, ví dụ cho Bash:

```sh
cwb doctor
s1=$(cwb new | python -c 'import json,sys; print(json.load(sys.stdin)["session_id"])')
s2=$(cwb new | python -c 'import json,sys; print(json.load(sys.stdin)["session_id"])')

cwb send "$s1" --prompt 'So sánh hai cách tổ chức API' --context 'Dự án FastAPI' --model instant --stream &
cwb send "$s2" --prompt 'Đọc cấu hình gói' --file pyproject.toml --stream &
wait

cwb continue "$s1" --prompt 'Tóm tắt ưu nhược điểm' --stream
cwb list
```

Ví dụ trên dùng lựa chọn mô phỏng `instant` trong Mock Adapter. Dùng `--context-file` để đọc context từ file UTF-8, `--prompt -` để nhận prompt từ stdin, và lặp `--file` để đính kèm nhiều file. Giới hạn mỗi request là 4 file, mỗi file tối đa 2 MiB.

| Lệnh | Kết quả |
| --- | --- |
| `cwb new` | ID phiên mới |
| `cwb send SESSION --prompt "..."` | ID request, trả về ngay sau khi tiếp nhận |
| `cwb continue SESSION --prompt "..."` | Gửi lượt tiếp theo với lịch sử đã hoàn tất của phiên |
| `cwb status REQUEST` | Trạng thái và thông tin lỗi nếu có |
| `cwb result REQUEST` | JSON gồm văn bản và danh sách artifact sau khi request kết thúc |
| `cwb result REQUEST --stream --after EVENT_ID` | Tiếp tục nhận SSE từ sau event cuối đã đọc, in mỗi event thành một dòng JSON |
| `cwb download REQUEST ARTIFACT --output ./result.json` | Ghi artifact vào file mới tại đường dẫn chỉ định |
| `cwb cancel REQUEST` | Yêu cầu hủy và trả trạng thái hiện tại |
| `cwb list` | Các phiên và ID request thuộc từng phiên |
| `cwb doctor` | Kết nối API và khả năng của provider |

API cho phép tối đa 4 request đang chạy trên các phiên khác nhau theo mặc định. Đổi giới hạn bằng `cwb serve --max-concurrent N`. Khi đầy, API trả HTTP 429 cùng `Retry-After`. Một phiên bận trả HTTP 409 để giữ thứ tự hội thoại. Timeout mặc định 120 giây và có thể đổi theo request với `--timeout`. Các lỗi provider có mã riêng trong `error.code`, ví dụ `timeout`, `connection` và `rate_limit`, kèm `retry_after` khi adapter biết thời gian chờ. Codex tự quyết định có gửi lại hay không.

Trạng thái, lịch sử và file nằm trong RAM của một tiến trình và mất khi server dừng. Chỉ request `completed` bổ sung lịch sử và công bố artifact. Mock tạo `mock-result.json` chứa thông tin kiểm thử và trả lại file đã nhận để kiểm tra round trip. Xem nội dung mẫu, ID artifact và lỗi bằng `result`.

## Kết nối Codex qua MCP

Plugin Codex cung cấp các tool MCP để kiểm tra provider, tạo và liệt kê phiên, gửi prompt, tiếp tục hội thoại, đọc trạng thái và kết quả, hủy request, và lấy thông tin bàn giao Manual. MCP dùng Local API của tiến trình CWB mà bạn đang chạy.

Từ thư mục repo, cài CWB vào môi trường Python 3.12 trở lên. Đảm bảo `cwb-mcp` nằm trên PATH của tiến trình Codex.

```sh
python -m pip install '.[mcp]'
codex plugin marketplace add "$PWD"
codex plugin add chatgpt-worker-bridge@cwb-local
```

Khởi động `cwb serve --provider manual` ở terminal riêng rồi mở phiên Codex mới. Trong Codex, yêu cầu kiểm tra provider bằng tool `doctor` của CWB. Với Codex Desktop, có thể chọn **CWB Local** trong Plugins Directory sau khi thêm marketplace.

Nếu bạn cài CWB trong virtualenv riêng hoặc chỉ muốn MCP, có thể bỏ qua marketplace và đăng ký executable theo đường dẫn tuyệt đối:

```sh
codex mcp add cwb -- /duong-dan/.venv/bin/cwb-mcp
codex mcp list
```

Chọn một cách đăng ký để tránh hai bộ tool trùng nhau. MCP mặc định gọi `http://127.0.0.1:8765`. Khi dùng cổng khác, đặt `CWB_URL` cho tiến trình MCP, ví dụ thêm `--env CWB_URL=http://127.0.0.1:9000` trước dấu `--` trong lệnh `codex mcp add`. MCP chỉ kết nối API loopback trên cùng máy.

Manual vẫn cần người dùng gửi và nhập kết quả từ ChatGPT App/Web. Dùng CLI để đính kèm file, tải artifact theo ID hoặc đọc SSE trực tiếp. Để thử MCP bằng dữ liệu mô phỏng, khởi động `cwb serve --provider mock`. Xem [tài liệu plugin Codex](https://developers.openai.com/codex/plugins/build) và [MCP trong Codex](https://developers.openai.com/codex/mcp).

## Dùng với ChatGPT App/Web

Khởi động server bằng `cwb serve --provider manual`. Trong terminal khác:

```sh
session=$(cwb new | python -c 'import json,sys; print(json.load(sys.stdin)["session_id"])')
request=$(cwb send "$session" --timeout 900 --prompt 'Đọc cấu hình gói và tóm tắt' --file pyproject.toml |
  python -c 'import json,sys; print(json.load(sys.stdin)["request_id"])')
cwb handoff "$request"
```

1. Đọc trường `chat` trong kết quả `handoff`. Với `new`, mở một chat riêng trong ChatGPT App/Web cho ID phiên này. Với `continue`, mở lại đúng chat của lượt trước.
2. Dùng `cwb handoff "$request" --prompt-only` để in prompt dưới dạng văn bản rồi dán vào ChatGPT. Đính kèm các file trong `files` nếu có. Để lấy lại bản file đã gửi vào bridge, dùng `cwb handoff "$request" --file-index 1 --output ./input.toml`.
3. Lưu câu trả lời vào `answer.md`, rồi chạy `cwb complete "$request" --text-file answer.md`. Nếu ChatGPT tạo file, tải file từ giao diện ChatGPT và thêm `--file ./artifact.ext` vào cùng lệnh. Có thể dùng `--text -` để nhập câu trả lời qua stdin.
4. Codex đọc `cwb result "$request"` và tải artifact bằng `cwb download`. Để hỏi tiếp, dùng `cwb continue "$session" --timeout 900 --prompt 'Câu hỏi tiếp theo'`, rồi chuyển lượt mới vào chat cũ.

Mỗi request có ID riêng và một lần nhập kết quả. Các request đang đợi vẫn tính vào giới hạn đồng thời. Timeout bao gồm thời gian thao tác trong ChatGPT. `cwb cancel` dừng request local. Nếu ChatGPT vẫn đang tạo câu trả lời, dùng nút dừng trong giao diện. `--model instant` ghi lại model mong muốn trong gói bàn giao để người dùng chọn nếu giao diện có sẵn. SSE báo tiến độ request local và phát câu trả lời khi nhập xong.

## Hiệu suất, usage và chi phí

### Mô hình vận hành phù hợp

Luồng phù hợp nhất là một batch có vài câu hỏi độc lập và mỗi câu có đầu ra dễ kiểm chứng. Ví dụ, Codex đọc repo một lần, rồi giao cho bốn chat riêng các việc như so sánh hai thiết kế API, rà các trường hợp đầu vào thiếu, phân tích dữ liệu mẫu và lập danh sách test. Mỗi prompt chỉ kèm bằng chứng đủ để trả lời. Yêu cầu ChatGPT trả về kết luận ngắn, giả định và tên file hoặc symbol liên quan. Sau đó Codex đối chiếu kết quả với repo, tích hợp và chạy test.

```mermaid
flowchart LR
    A["Codex đọc repo và chia việc"] --> B["CWB tạo request theo từng phiên"]
    B --> C["Người dùng gửi prompt vào các chat riêng"]
    C --> D["Nhập kết quả và file về từng request"]
    D --> E["Codex đối chiếu, tích hợp và chạy test"]
```

Bắt đầu với 2–4 phiên nếu tài khoản đáp ứng. Chỉ giữ cùng phiên khi lượt mới cần kết quả lượt trước. Các request đang đợi thao tác tay cũng chiếm chỗ trong giới hạn local của CWB. Khi gặp giới hạn của ChatGPT, giảm số phiên đang thực hiện và chờ theo thông báo của dịch vụ. Số phiên local có thể chạy đồng thời phụ thuộc vào cấu hình CWB. Thời gian thực tế còn phụ thuộc vào tài khoản ChatGPT, thao tác của người dùng và độ dài từng lượt.

Lợi ích đến từ việc Codex đọc một bản kết quả ngắn thay cho việc tự suy luận và lặp nhiều lượt cho toàn bộ batch. Giảm độ dài prompt đầu vào của ChatGPT giúp người dùng chuẩn bị nhanh hơn. Giảm độ dài kết quả trả về cho Codex giúp tiết kiệm phần usage ngay trên Codex. Nếu đầu ra cần nhiều vòng sửa, các phiên phụ thuộc chặt vào nhau, hoặc Codex phải đọc lại toàn bộ nội dung, phần tiết kiệm có thể mất.

### Số đo local

Đo một lần qua HTTP loopback trên Codex Cloud với Python 3.12 và một tiến trình Uvicorn. Gửi tuần tự 60 request sau 10 lượt làm nóng. Mỗi request có cùng prompt ngắn và không gửi file. p50 là trung vị, p95 là mốc mà khoảng 95% lượt đo hoàn thành trong thời gian đó.

| Phép đo | p50 | p95 |
| --- | ---: | ---: |
| Từ khi gửi `POST /send` tới lúc nhận HTTP 202 | 1,52 ms | 2,43 ms |
| Từ khi gửi `POST /send` tới event SSE hoàn tất | 13,30 ms | 13,82 ms |

Mock Adapter tự chờ khoảng 10 ms trước khi phát đoạn phản hồi trong phép đo này. Các mốc trên chỉ phản ánh bridge và adapter mô phỏng trong môi trường đo. Thời gian ChatGPT suy luận, thao tác copy/paste, tài khoản bị giới hạn và tải file cần đo riêng.

### Ví dụ tính cho một batch 4 việc

Các giá trị bên dưới là giả định để minh họa. Điểm usage là đơn vị giả lập cho phép so sánh trong cùng một bài đo, không quy đổi thành token, credit hoặc giá của OpenAI.

| Chỉ số | Chạy hoàn toàn trong Codex | Chạy qua CWB Manual |
| --- | ---: | ---: |
| Usage Codex cho cả batch | 40 điểm | 6 điểm chuẩn bị + 19 điểm kiểm chứng/tích hợp + 1 điểm kỳ vọng cho lượt sửa = 26 điểm |
| Tổng thời gian đến khi đầu ra được kiểm chứng | 20 phút | 13 phút |
| Thời gian thao tác tay tăng thêm | 0 phút so với mốc ban đầu | 2 phút |

- **Usage Codex giảm 35%.** (40 − 26) ÷ 40 = 35%. Mốc hoà vốn của usage là 40 điểm. Nếu việc kiểm lại, sửa và tích hợp đẩy tổng usage của luồng CWB vượt 40 điểm, batch đó tốn thêm usage Codex.
- **Thời gian batch giảm 35% trong kịch bản này.** Giả sử chuẩn bị 2 phút, gửi lần lượt 4 prompt mất 0,5 phút mỗi lượt, mỗi chat xử lý trong 5 phút kể từ lúc gửi xong, rồi nhập kết quả và kiểm chứng trong 4 phút. Chat cuối được gửi xong ở phút 4 và hoàn tất ở phút 9. Cả batch hoàn tất ở phút 13. Mức giảm là (20 − 13) ÷ 20 = 35%, nhờ các lượt ChatGPT có thể chồng thời gian. Nếu mỗi chat phải chờ chat trước, tính lại tổng thời gian theo thứ tự đó.
- **Tiền thực trả phụ thuộc chi phí biên.** CWB Manual không phát sinh phí gọi API OpenAI trực tiếp. Nếu cả hai cách dùng cùng những gói thuê bao đã trả và batch không làm phát sinh mua thêm quota, chi phí dịch vụ tăng thêm là 0 đồng trong ví dụ. Hai phút thao tác tay tăng thêm, nếu định giá 200.000 đồng/giờ, tương đương khoảng 6.667 đồng. Nếu 14 điểm Codex tiết kiệm thực sự giúp tránh được một khoản mua thêm, điểm hoà vốn của ví dụ là 6.667 ÷ 14 ≈ 476 đồng cho mỗi điểm. Mốc này giả sử chi phí tăng thêm cho ChatGPT và hạ tầng đều bằng 0. Nếu có chi phí đó, cộng chúng vào 6.667 đồng trước khi chia cho 14. Giá trị của 7 phút hoàn thành sớm hơn có thể được tính riêng nếu nó có tác động thực tế.

Để đo trên tài khoản của bạn, chạy hai cách trên các batch tương đương, giữ nguyên tiêu chí hoàn thành. Ghi riêng mức tăng usage Codex nếu giao diện cung cấp, số lượt ChatGPT, thời gian chờ, phút thao tác tay và số lần làm lại. Chỉ tính kết quả đạt cùng tiêu chí kiểm chứng. Nếu bảng usage không có số theo tác vụ, so sánh trong khoảng thời gian thử mà bạn có thể tách được các lượt liên quan. Dùng công thức (mốc Codex − mốc CWB) ÷ mốc Codex cho từng đại lượng có số liệu và mốc ban đầu lớn hơn 0.

## Provider Adapter

`cwb.provider.Provider` khai báo model, hỗ trợ file và trả về async generator của các đoạn văn bản hoặc artifact. CWB cung cấp ID phiên, ID request, lượt hiện tại và lịch sử riêng của phiên. Adapter có thể ánh xạ ID phiên sang hội thoại bên ngoài khi có giao diện được hỗ trợ. Với provider HTTP, adapter cần ánh xạ lỗi kết nối hoặc HTTP 429 thành `ProviderError` và giữ `Retry-After` nếu có. API khởi tạo adapter qua `create_app(provider=...)`. CLI và giao thức Local API giữ nguyên khi thay adapter.

Chạy kiểm thử bằng `python -m pytest`.
