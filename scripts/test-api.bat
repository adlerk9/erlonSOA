@echo off
echo Teste completo da API SOA...

echo.
echo 1. Verificando servicos...
call scripts/wait-for-services.bat

echo.
echo 2. Registrando usuario (john_doe)...
curl -s -X POST http://localhost:8000/usuarios/registrar ^
  -H "Content-Type: application/json" ^
  -d "{\"username\":\"john_doe\",\"password\":\"senha123\"}"

echo.
echo.
echo 3. Testando registro duplicado (esperado: erro)...
curl -s -X POST http://localhost:8000/usuarios/registrar ^
  -H "Content-Type: application/json" ^
  -d "{\"username\":\"john_doe\",\"password\":\"outrasenha\"}"

echo.
echo.
echo 4. Login...
curl -s -X POST http://localhost:8000/usuarios/login ^
  -H "Content-Type: application/json" ^
  -d "{\"username\":\"john_doe\",\"password\":\"senha123\"}"

echo.
echo.
echo 5. Criando post 1...
curl -s -X POST http://localhost:8000/posts ^
  -H "Content-Type: application/json" ^
  -d "{\"text\":\"Meu primeiro post na API SOA\",\"user_id\":1}"

echo.
echo.
echo 6. Criando post 2...
curl -s -X POST http://localhost:8000/posts ^
  -H "Content-Type: application/json" ^
  -d "{\"text\":\"Segundo post de teste\",\"user_id\":1}"

echo.
echo.
echo 7. Listando posts...
curl -s http://localhost:8000/posts

echo.
echo.
echo 8. Buscando posts do usuario 1...
curl -s http://localhost:8000/usuarios/1/posts

echo.
echo.
echo 9. Verificando metricas...
curl -s http://localhost:8000/metrics | findstr /C:"requests_total" | findstr /V "#"

echo.
echo Teste finalizado.
pause
