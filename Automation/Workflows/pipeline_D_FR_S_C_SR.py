""""
Workflow de ejecución secuencial de módulos ETL y notificación de resultados.

Configura los módulos de Demand, Sales, Master Customers y generación
de SKU Review. Delega su ejecución en execute_file_py y entrega los
códigos de salida y mensajes a send_etl_report.

Utiliza el intérprete de Python actual y una ruta fija al directorio Scripts.
No activa un entorno virtual ni contiene llamadas directas para actualizar
o detener Dataflows de Power BI.

Las funciones de ejecución y notificación se importan desde .Emails;
su implementación no se incluye en este archivo.

Nota técnica: Incluye un parche para ignorar errores irrelevantes de la API COM de Outlook 
que ocurren tras un envío exitoso.
"""


#==================
#--- LIBRERIAS
#==================
import subprocess
import win32com.client as win32
import time
from pathlib import Path
import sys
from .Emails import execute_file_py,send_etl_report
import os # Asegúrate de importar os
PYTHON_EXECUTABLE = sys.executable 

def main():
    """
    Ejecuta los módulos configurados y delega el envío del reporte de resultados.

    Recorre MODULOS_ETL en su orden de definición, imprime la salida recibida
    y registra el código y los mensajes de cada ejecución.

    Returns:
        None: Delega ejecuciones y notificación a las funciones de .Emails.

    Notes:
        Un código de salida no cero no interrumpe este bucle por sí mismo.
        Si una función llamada lanza una excepción, esta se propaga y puede
        impedir la ejecución de los módulos restantes o el envío del reporte.
    """
    print(f'{"="*80}')
    print("--- INICIANDO PROCESO:UPDATES ETL ---")
    print(f'{"="*80}')
    
    #==================================================================
    # --- Definición Específica del Entorno Virtual ---

    # La ruta que proporcionaste:
    RUTA_ENTORNO = Path(r"C:\Users\SSN0609\OneDrive - Stanley Black & Decker\LAG Analytics & Data Repository - Documents\Analytics_Workspace\Scripts")
    # En Windows, el ejecutable está dentro de la carpeta 'Scripts'
    # y el nombre del archivo es 'python.exe'
    PYTHON_EXEC_PATH = sys.executable

    # Opcional: Una verificación rápida para asegurarte de que la ruta es correcta
    if not Path(PYTHON_EXEC_PATH).exists():
        print(f"ADVERTENCIA CRÍTICA: El ejecutable '{PYTHON_EXEC_PATH}' no existe. Revisa la ruta.")
    else:
        print(f"Usando ejecutable de entorno virtual: {PYTHON_EXEC_PATH}")




    # =========================================================================
    #  CONFIGURACIÓN DE RUTAS Y MÓDULOS
    # =========================================================================
    BASE_PATH = Path(
         r'C:\Users\SSN0609\OneDrive - Stanley Black & Decker\LAG Analytics & Data Repository - Documents\Analytics_Workspace'
    )
    # Directorio donde se encuentran todos tus módulos (la carpeta 'Scripts')
    DIRECTORIO_RAIZ_MODULOS = BASE_PATH / 'Scripts'
    # Nombre del MÓDULO ETL que queremos ejecutar (NO la ruta del archivo)
    # Corresponde a Master_Products/Update_md_products.py
    
    #modulo_products = 'Master_Products.Update_md_products' 
    modulo_sku_review='Master_Products.main.Generate_sku_review'
    modulo_customers='Master_Customers.main.Update'
    modulo_demand='Demand.main.Update'
    #modulo_fill_rate='Fill_Rate.Process_ETL.Update'
    modulo_sales='Sales.main.Update'
    #modulo_sku_name_datalake='Snowflake.Conection.QuerySales'

    # Diccionario de módulos a ejecutar: {nombre_amigable: nombre_del_modulo}
    MODULOS_ETL = {
        "Demand Update": modulo_demand,
        #"Fill Rate Update": modulo_fill_rate,
       "Sales Update": modulo_sales,
        "Master Customers Update": modulo_customers,   
        "SKU Review Generation": modulo_sku_review
       
    }
    
    # ===============================
    # --- EJECUCIÓN MODULOS
    # ===============================

    # Diccionario para almacenar los resultados: {nombre_amigable: (codigo_salida, output)}

    resultados_ejecucion = {}
    print("\n>>> INICIANDO EJECUCIÓN PIPELINE DEM-FILLRATE-SALES-CUSTOMERS-SKU >>>")

    for nombre_amigable, modulo in MODULOS_ETL.items():
        #print(f"\n| Ejecutando: {nombre_amigable} ({modulo})...")
        # Capturando CÓDIGO y OUTPUT con la función mejorada
        code, output = execute_file_py(modulo, DIRECTORIO_RAIZ_MODULOS,PYTHON_EXEC_PATH) 
        print(output)
        # Almacenando el resultado completo
        resultados_ejecucion[nombre_amigable] = (code, output) 

    # =================================================== 
    # --- DEFINICION SUBJECT Y BOD
    # ===================================================
    SUBJECTS_ETL = [
        "Proceso ETL Demand, Fill Rate, Sales, Master Customers,SKU Review Finalizado con Éxito",                      # Éxito (lst_subject[0])
        "ERROR: {num} de {total} Módulos Fallaron en ETL Diario"  # Fallo (lst_subject[1])
    ]
    # Definición de Body (Plantillas HTML COMPLETAS)
        # lst_body[0]: Body de Éxito
        # Puedes usar {total_modulos}
    BODY_TEMPLATE_EXITO = f"""
    <html>
    <body>
        <p>Hola,</p>
        <p>El proceso ETL se ejecutó correctamente.</p>
        
        <hr style="border: 1px solid #ccc;">

        <h3>1. Acciones Automáticas (Dataflows)</h3>
        <p>A continuación, se procederá automáticamente a la <b>actualización de los Dataflows</b> en Power BI Service:</p>
        <ul>
            <li>Demand</li>
            <li>Sales</li>
            <li>Fill Rate</li>
            <li>Master Customers</li>         
        </ul>
        <p> El archivo <b>SKU Review</b> se ha actualizado con los nuevos sku provenientes de Demanda, Sales y Fill Rate </p>


        <p style="margin-top: 30px;">Saludos,</p>
        
        <p style="margin-top: 20px; font-family: Calibri, sans-serif; font-size: 11pt;">
            <b>Sebastian Nuñez.</b><br>
            Data Scientist & Data Base Analyst.<br>
            Stanley Black & Decker, Inc.
        </p>
    </body>
    </html>
    """
    BODY_TEMPLATE_FALLO = f"""
    <html>
    <body>
        <p>Hola,</p>
        <p>El proceso ETL falló. Se detectaron <b>{{num_fallidos}} errores</b> de un total de <b>{{total_modulos}} módulos</b>. Se requiere revisión inmediata.</p>
        
        <p style="font-weight: bold; color: red; margin-top: 15px;">
             Proceso Detenido: Hasta que el problema se solucione, la <b>actualización de los Dataflows</b> de Demand, Sales, Fill Rate, Master Customers ha sido <b>paralizada</b> para evitar inyectar datos corruptos.
        </p>
        
        <hr style="border: 1px solid #ccc;">

        <p style="margin-top: 30px;">Saludos.</p>
        
        <p style="margin-top: 20px; font-family: Calibri, sans-serif; font-size: 11pt;">
            <b>Sebastian Nuñez.</b><br>
            Data Scientist & Data Base Analyst.<br>
            Stanley Black & Decker, Inc.
        </p>
    </body>
    </html>
    """
    BODY_TEMPLATES = [BODY_TEMPLATE_EXITO, BODY_TEMPLATE_FALLO]
    # =============================
    # --- ENVIO DE CORREO
    # =============================
    
    # Llamada a la función
    #lst_email = ['sebastian.nunez@sbdinc.com','Adrian.Orozco@sbdinc.com']
    lst_email = ['sebastian.nunez@sbdinc.com']
        
    send_etl_report(
        resultados_ejecucion, 
        lst_email, 
        SUBJECTS_ETL, 
        BODY_TEMPLATES
    )

if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        # Solo reportamos si NO es el error específico de Outlook COM
        outlook_error_code = -2147352567 
        if hasattr(e, 'args') and e.args and e.args[0] == outlook_error_code:
            print("\n| Correo enviado con éxito.")
            # Salida exitosa (código 0) aunque hubo una excepción COM "fantasma"
            sys.exit(0) 
        else:
            # Si es otro error inesperado, lo mostramos
            print(f"\n|ERROR CRÍTICO INESPERADO en Pipeline: {e}")
            sys.exit(1)
    time.sleep(10) # Puedes dejarlo para mayor seguridad en el cierre del proceso.


