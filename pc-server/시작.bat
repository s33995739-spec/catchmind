@echo off
chcp 65001 >nul
cd /d "%~dp0"
title 캐치마인드 서버
where node >nul 2>nul
if errorlevel 1 (
  echo Node.js가 설치되어 있지 않아요.
  echo 열리는 사이트에서 LTS 버전을 설치한 뒤, 이 파일을 다시 더블클릭해 주세요.
  start "" "https://nodejs.org/ko/download"
  pause
  exit /b
)
node server.js
pause
