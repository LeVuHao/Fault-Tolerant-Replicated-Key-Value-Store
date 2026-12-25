@echo off
cd /d "%~dp0"
title PRIMARY NODE (PORT 8001)
color 0B
echo ======================================================================
echo    KHOI DONG PRIMARY NODE (PORT 8001)
echo ======================================================================
mvn -Pprimary exec:java
pause
