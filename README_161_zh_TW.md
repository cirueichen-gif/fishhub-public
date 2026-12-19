# FishHub Step 161：擁有者管理群組與一般對話

## 目的

已驗證的 workspace 擁有者（`Principal125` kind=`person`、`is_owner=True`，
以 `/api/v1/owner/login` 取得 owner token）可以在自己的 workspace 裡：

- 建立群組：`POST /api/v1/rooms`
- 管理群組：`POST /api/v1/rooms/{roomId}/manage` 的
  `add_members`、`remove_members`、`set_members`、`rename`、
  `set_bulletin`、`new_thread`、`archive`
- 管理一般對話：`POST /api/v1/threads/{threadId}/manage` 的
  `close`、`rename`、`set_main`、`move_folder`

成員 bot（chief 與非 chief）的既有權限規則不變；非 chief 成員仍不得建立或管理
群組，非 owner 的人員也仍被拒絕。所有查詢與異動都綁定 token 所屬 workspace，
因此對其他 workspace 的 room/thread 會得到 `room not found`／`thread not found`
（404）或 403。

## 實作

- `eventapi93.py`：新增 constructor 參數 `owner_manages`（型別必須是 bool）。
  為相容 Step 131 的既有行為，直接建構 `EventApi93` 時預設為 `False`；
  `SessionDaemon112`、`assemble_thread_host135` 與 standalone 宿主預設傳入
  `True`。`_owner_manages()` 只在 principal 為 verified owner person 且
  `owner_reads` 開啟且 `owner_manages` 為 True 時成立。
- `roomwrite107.py` / `roommanage108.py`：`create_room`、`manage_room` 新增
  `is_owner=False`。owner 為 True 時略過 `fish_members65.is_chief` 查詢，
  仍驗證 workspace 與 id 格式；送進 `ThreadRoomStore.manage_room` 的
  `created_by` 為 owner 的 person id。
- `threads65.py` / `threadmanage119.py`：`close_thread`、`rename_thread`、
  `set_main_thread`、`move_thread_folder`、`manage_room` 新增 `is_owner`
  參數。owner 可管理自己 workspace 內任何 bot 或 person 建立的對話；
  `set_main` 會以該對話所屬 bot 為主詞，`move_folder` 使用該 bot 的資料夾。
- `test_step161.py`：覆蓋 owner 建立群組、七種群組 action、四種對話 action、
  跨 workspace 拒絕、非 owner 與非 chief 成員仍 403、chief 行為不變，
  以及 `owner_manages` 相容性與型別驗證。

## 驗證

```powershell
python -B -X utf8 -m unittest -v test_step161
python -B -m unittest discover -p "test*.py"
python -B verify_package.py --strict
python -B selftest138.py
```
