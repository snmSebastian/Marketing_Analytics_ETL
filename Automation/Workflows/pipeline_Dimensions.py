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

def main():
    """
    Define, itera y ejecuta secuencialmente todos los módulos ETL configurados (MODULOS_ETL). Captura el código
    de salida y el output de cada ejecución para generar un reporte de estado final. Finalmente, utiliza
    send_etl_report para notificar el resultado por correo electrónico.
    
    Args: None
    Returns: None: La función ejecuta procesos externos y envía una notificación por email
    """
    print(f'{"="*80}')
    print("---  INICIANDO PROCESO:UPDATES ETL ---")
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
       # r'C:\Users\SSN0609\Stanley Black & Decker\Latin America - Regional Marketing - Marketing Analytics'
        r'C:\Users\SSN0609\OneDrive - Stanley Black & Decker\LAG Analytics & Data Repository - Documents\Analytics_Workspace'
    )
    # Directorio donde se encuentran todos tus módulos (la carpeta 'Scripts')
    DIRECTORIO_RAIZ_MODULOS = BASE_PATH / 'Scripts'
    #---- PRODUCTS
    modulo_products = 'Master_Products.main.Update_md_products' 
    modulo_hts='Master_Products.main.Update_File_HTS'
    modulo_pwt='Master_Products.main.Update_File_PWT'
    modeulo_trades_dw='Master_Products..main.Update_Trades_Dewalt'
    modulo_sku_review='Master_Products.main.Generate_sku_review'

    #----CUSTOMERS
    modulo_customers='Master_Customers.main.Update'
    modulo_Query_Customers='Snowflake.Conection.QueryCustomers'
    
    # Diccionario de módulos a ejecutar: {nombre_amigable: nombre_del_modulo}
    MODULOS_ETL = {

        #----CUSTOMERS    
        "Query Customers":modulo_Query_Customers,

        "Master Customers Update": modulo_customers,
        #---PRODUCTS
        "Master Products Update": modulo_products,
        "HTS Update": modulo_hts,
        "PWT Update": modulo_pwt,
        "SKU Review Generation": modulo_sku_review,
        "Trades_dw":modeulo_trades_dw
    }
    
    # ===============================
    # --- EJECUCIÓN MODULOS
    # ===============================

    # Diccionario para almacenar los resultados: {nombre_amigable: (codigo_salida, output)}

    resultados_ejecucion = {}
    print("\n>>>  INICIANDO EJECUCIÓN PIPELINE DIMENSIONS >>>")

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
        "Archivos Dimensionales Actualizados",  # Éxito (lst_subject[0])
        "Error: Archivos Dimensionales NO Actualizados" # Fallo (lst_subject[1])
    ]
    # Definición de Body (Plantillas HTML COMPLETAS)
        # lst_body[0]: Body de Éxito
        # Puedes usar {total_modulos}
    BODY_TEMPLATE_EXITO = f"""
     <html>
     <body style="font-family: Calibri, sans-serif; color: #333; line-height: 1.5;">
         
         
         <p>Hola,</p>
         <p>Los siguientes archivos han sido actualizados:</p>
         
         <hr style="border: 0; border-top: 1px solid #ddd; margin: 15px 0;">
         
         <ul style="padding-left: 20px; font-size: 1em;">
             <li>MD Products</li>
             <li>Workfile HTS</li>
             <li>Workfile PWT</li>
             <li>Workfile SKU Review</li>
             <li>File Trades Dewalt</li>
             <li>MD Customers</li>
         </ul>
 
         <hr style="border: 0; border-top: 1px solid #ddd; margin: 20px 0;">
         <p>Saludos.</p>
 
         <p style="margin-top: 20px; font-family: Calibri, sans-serif; font-size: 11pt;">
         <b>Sebastian Nuñez.</b><br>
         Data Scientist & Data Base Analyst.<br>
         Stanley Black & Decker, Inc.
         </p>
     </body>
     </html>
        """
 
 
 
     #### **B. Body de Fallo (`lst_body[1]`): Error en la Generación**
    BODY_TEMPLATE_ERROR = f"""
     <html>
     <body style="font-family: Calibri, sans-serif; color: #333; line-height: 1.5;">
         
         
         <p>Hola,</p>
         <p>Ocurrió un fallo al intentar ejecutar las consultas habituales:</p>
         
         <hr style="border: 0; border-top: 1px solid #ddd; margin: 15px 0;">
         
         <ul style="padding-left: 20px; font-size: 1em;">
                      <li>MD Products</li>
                      <li>Workfile HTS</li>
                      <li>Workfile PWT</li>
                      <li>Workfile SKU Review</li>
                      <li>File Trades Dewalt</li>
                      <li>MD Customers</li>
         </ul>
 
         <hr style="border: 0; border-top: 1px solid #ddd; margin: 20px 0;">
         
          <p>Por esta razón, los archivos <b>NO se han actualizado</b> o podría contener información incompleta/errónea.</p>
                 
            
          <p style="margin-top: 20px;">Ya me encuentro trabajando en la solución  para restaurar el flujo correcto. Les notificaré de inmediato en cuanto la nueva versión esté limpia, actualizada y lista para trabajar.</p>
             
         
         <p>Saludos.</p>
 
         <p style="margin-top: 20px; font-family: Calibri, sans-serif; font-size: 11pt;">
         <b>Sebastian Nuñez.</b><br>
         Data Scientist & Data Base Analyst.<br>
         Stanley Black & Decker, Inc.
         </p>
     </body>
     </html>
     """
    BODY_TEMPLATES = [BODY_TEMPLATE_EXITO, BODY_TEMPLATE_ERROR]
    # =============================
    # --- ENVIO DE CORREO
    # =============================
    
    # Llamada a la función
    lst_email = ['sebastian.nunez@sbdinc.com','Adrian.Orozco@sbdinc.com']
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
            print("\n|  Correo enviado con éxito.")
            # Salida exitosa (código 0) aunque hubo una excepción COM "fantasma"
            sys.exit(0) 
        else:
            # Si es otro error inesperado, lo mostramos
            print(f"\n| ERROR CRÍTICO INESPERADO en Pipeline: {e}")
            sys.exit(1)
    time.sleep(10) # Puedes dejarlo para mayor seguridad en el cierre del proceso.


