@echo off
rem ============================================================
rem  tpf-replica - compila (Maven) e arranca uma replica
rem  Uso: replica.bat <id> <url> <quotaBytes> [token]
rem   1.o registo:  replica.bat r1 ws://localhost:8765 8388608 <token de /replica-token>
rem   seguintes:    replica.bat r1 ws://localhost:8765 8388608
rem  Cada replica usa a pasta dados-<id>\ e escreve eventos-<id>.txt aqui.
rem ============================================================
setlocal
chcp 65001 >nul
cd /d "%~dp0"

where javac >nul 2>nul || if exist "D:\androidstudio\jbr\bin\javac.exe" set "JAVA_HOME=D:\androidstudio\jbr"
if defined JAVA_HOME set "PATH=%JAVA_HOME%\bin;%PATH%"
where java >nul 2>nul || (echo ERRO: Java 17+ nao encontrado. & goto fim)

where mvn >nul 2>nul || if exist "%USERPROFILE%\tools\apache-maven-3.9.9\bin\mvn.cmd" set "PATH=%USERPROFILE%\tools\apache-maven-3.9.9\bin;%PATH%"

if not exist target\tpf-replica.jar (
    where mvn >nul 2>nul || (echo ERRO: Maven nao encontrado ^(ver README.md^). & goto fim)
    echo A compilar...
    call mvn -q -B package || (echo ERRO a compilar. & goto fim)
)

title replica %1
java -Dstdout.encoding=UTF-8 -jar target\tpf-replica.jar %*

:fim
endlocal
