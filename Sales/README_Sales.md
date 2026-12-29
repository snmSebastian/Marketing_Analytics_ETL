# ⚙️ Funciones Compartidas de Procesamiento ETL

> Esta carpeta contiene el archivo **Process File**, que reúne funciones reutilizables para leer, limpiar, transformar y guardar datos.

---

## 1. ¿Dónde se utilizan? 🧩

Las funciones de **Process File** se reutilizan en los procesos ETL de:

- Sales.
- Demand.
- Fill Rate.
- Productos.
- Customers.

Cada proceso utiliza las funciones que necesita. No todos aplican los mismos cálculos ni requieren las mismas tablas de referencia.

---

## 2. ¿Qué funciones contiene? 🛠️

| Grupo | Funcionalidad |
| :--- | :--- |
| **Lectura y escritura** | Consolida archivos Parquet y guarda resultados por período. |
| **Limpieza y formato** | Normaliza SKU, prepara textos y convierte columnas numéricas. |
| **Claves y cruces** | Construye claves y asigna regiones mediante tablas de referencia. |
| **Métricas de ventas** | Calcula NSV, precio unitario, métricas NPI y baterías vendidas; también clasifica clientes Sodimac. |

---

## 3. ¿Cómo se utiliza? ▶️

**Process File no ejecuta un proceso ETL completo por sí solo.**

Los scripts de cada proceso importan sus funciones y se encargan de:

1. Cargar los datos y las referencias necesarias.
2. Definir el orden de las transformaciones.
3. Indicar dónde se guardan los resultados.

**Dependencias:** pandas, NumPy y PyArrow. La función `read_files_parquets` requiere pandas >= 2.0.

---

## 4. Consideraciones ⚠️

- Las columnas deben tener los nombres esperados por cada función.
- Algunas funciones modifican directamente los datos recibidos.
- La lectura puede omitir archivos con errores y devolver datos parciales.
- La escritura por período puede sobrescribir archivos existentes; no combina registros con el histórico.