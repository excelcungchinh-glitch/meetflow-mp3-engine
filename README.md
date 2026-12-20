---
title: MeetFlow MP3 Engine
emoji: 🎵
colorFrom: blue
colorTo: indigo
sdk: docker
app_port: 7860
---

# MeetFlow MP3 Engine v2.0
Server `ffmpeg` tự động tải video họp `.mp4` từ Google Drive, **tự động chia nhỏ đều nhiều đoạn cho video dài (`≤ 60 / 90 / 120 phút`)**, tách âm thanh `.mp3` gọn nhẹ và lưu lại lên Google Drive.

- Hỗ trợ hàng đợi đa người dùng (`MAX_CONCURRENT_JOBS=2`).
- Tự động bỏ qua nếu file MP3 đã tồn tại trên Drive (Smart Skip).
- Hỗ trợ bảo mật tùy chọn qua biến môi trường `MEETFLOW_API_KEY`.
