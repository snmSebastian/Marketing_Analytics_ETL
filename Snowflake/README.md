# ❄️ Snowflake Connection: El Puente a la Nube

## ¿Para qué hice esto realmente?
Este módulo es el "enchufe universal". Lo creé para no tener que configurar credenciales, motores de SQLAlchemy o parámetros de red en cada script. Si mañana Snowflake cambia la forma de autenticarse, solo lo corrijo aquí y todo el ecosistema (Demand, Sales, Master Products) sigue funcionando sin enterarse. Es la única puerta de entrada a la data corporativa.

## Notas
- **La VPN es Obligatoria:** Si el script se queda "colgado" al inicio sin dar error, es 100% seguro que olvidé conectar la VPN de la empresa. Snowflake no responde fuera de la red segura.
- **Variables de Entorno:** Las credenciales no deben estar en el código (hardcoded). Si falla el login, revisa si las variables de entorno o el archivo de configuración local tienen el usuario/password correcto.
- **El Ampersand en las Rutas:** Al igual que en Automation, si este módulo intenta leer un archivo de configuración en una ruta con `&`, podría fallar si no se maneja con rutas literales.
- **Consumo de Créditos:** Recuerda que cada query "despierta" el warehouse de Snowflake. No lo uses para pruebas triviales que podrías hacer con un CSV local.

---
