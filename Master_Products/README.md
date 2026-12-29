# 📦 Funciones de Procesamiento de Productos

> Esta carpeta contiene funciones para identificar SKU nuevos, completar información del maestro de productos y asignar clasificaciones.

---

## 1. ¿Qué hace? 🧩

| Grupo | Funcionalidad |
| :--- | :--- |
| **Productos nuevos** | Compara los SKU de Sales, Fill Rate y Demand con el maestro y devuelve los que aún no existen. |
| **SKU Base** | Busca el prefijo más largo que coincida con un SKU base conocido. |
| **Información y GPP** | Completa valores ausentes desde tablas de referencia, busca GPP por portafolio y valida códigos. |
| **Atributos** | Aplica reglas sobre SKU y descripciones para asignar tipo de energía, baterías, voltaje, Bare y submarca. |
| **Proyectos** | Asigna proyectos, Dewalt XR, clasificación industrial, Perform & Protect y Power Connect. |
| **Clasificación Stanley** | Asigna categorías principales y cruza referencias de accesorios. |
| **Revisión del maestro** | Identifica SKU base asociados a distintas combinaciones de SBU y categoría. |

---

## 2. ¿Qué información necesita? 📥

Según la función utilizada:

- Datos de Sales, Fill Rate y Demand.
- Maestro de productos y SKU base conocidos.
- Referencias de GPP y listado de SKU PSD.
- Tablas de proyectos, líneas de producto y accesorios.

Los nombres de las columnas y los formatos de las claves deben coincidir con los utilizados por cada función.

---

## 3. ¿Cómo se utiliza? ▶️

El archivo es una biblioteca de funciones: **no ejecuta un proceso completo por sí solo**.

Otro script se encarga de:

1. Cargar las fuentes y referencias.
2. Llamar a las funciones en el orden necesario.
3. Revisar y guardar los resultados.

**Dependencias:** pandas, NumPy y acceso al módulo `Fill_Rate.Process_ETL.Process_Files`, del que se importan funciones.

---

## 4. ¿Qué devuelve? 📤

- Una tabla de SKU nuevos para completar o revisar.
- Datos de productos enriquecidos con clasificaciones y atributos.
- Valores individuales, como SKU base, GPP, voltaje o cantidad de baterías.
- Una tabla de inconsistencias de clasificación para revisión.

Este archivo no guarda resultados ni realiza consultas directas a Snowflake.

---

## 5. Consideraciones ⚠️

- Los atributos se asignan mediante reglas de texto; no constituyen una verificación de las características técnicas del producto.
- Algunas funciones modifican directamente los DataFrames recibidos.
- Las asignaciones de proyectos buscan primero por `SKU` y después por `SKU Base`.
- Varias referencias conservan la primera coincidencia cuando hay claves duplicadas.
- Los cambios en las reglas afectan a los datos que vuelvan a procesarse; no actualizan automáticamente archivos históricos.
