# 🚀 Orquestación de Flujos de Trabajo (`Workflows`)

**Ruta:** `scripts/Automation/Workflows/`

> ⭐ **Propósito:** Esta carpeta contiene los workflows que ejecutan secuencias de módulos Python, recopilan sus resultados y solicitan el envío de un reporte por correo electrónico.

---

## 1. Componentes 🧩

| Componente | Función |
| :--- | :--- |
| **Orquestadores (`pipeline_*.py`)** | Definen los módulos que se ejecutan, su orden, los destinatarios y las plantillas de notificación. |
| **`Emails.py`** | Proporciona `execute_file_py` para ejecutar módulos y `send_etl_report` para generar y enviar el reporte. |

Los workflows revisados cubren dos secuencias:

- **Consultas:** Demand, Demand Snapshot, Sales, nombres de SKU, EDAS, Customers y Sodimac EDAS.
- **Actualizaciones ETL:** Demand, Sales, Master Customers y generación de SKU Review. Fill Rate está desactivado en la configuración compartida.

---

## 2. ¿Cómo funciona? ⚙️

1. Define el directorio de módulos y utiliza el intérprete de Python actual.
2. Recorre las entradas de `MODULOS_ETL` en su orden de definición.
3. Ejecuta cada módulo mediante `execute_file_py`.
4. Guarda su código de salida y los mensajes recibidos.
5. Entrega los resultados a `send_etl_report`, junto con destinatarios y plantillas HTML.

**Importante:** Un código de salida distinto de cero no detiene el bucle por sí mismo. Una excepción sí puede interrumpir el workflow antes de completar las ejecuciones o enviar el reporte.

---

## 3. Configuración 📝

Cada orquestador define:

| Elemento | Qué controla |
| :--- | :--- |
| `DIRECTORIO_RAIZ_MODULOS` | Ubicación de los paquetes que se ejecutan. |
| `PYTHON_EXEC_PATH` | Intérprete utilizado; actualmente toma `sys.executable`. |
| `MODULOS_ETL` | Módulos activos y orden de ejecución. |
| `SUBJECTS_ETL` | Asuntos previstos para éxito y fallo. |
| `BODY_TEMPLATES` | Plantillas HTML del reporte. |
| `lst_email` | Destinatarios del correo. |
