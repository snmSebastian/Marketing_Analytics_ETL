"""
Funciones de lectura y preparación de datos de Fill Rate.

Consolida archivos Excel, asigna países mediante una tabla de referencia
y prepara nombres de columnas, períodos y clasificaciones.

Las funciones reciben rutas o DataFrames. Algunas modifican los objetos
recibidos e imprimen mensajes de lectura o error.

Este archivo no incluye un flujo de ejecución ni escribe archivos de salida.
"""



#--------------------------------------------------
#---------------- LIBRERIAS -----------------------
#--------------------------------------------------
# Liberia
import pandas as pd
import numpy as np

# Permite buscar y recuperar una lista de nombres de archivos que coinciden con un patrón específico.
import glob
import os


# Lectura de archivos
def read_files(input_path):
    """
    Consolida archivos Excel y normaliza sus columnas como texto.

    Args:
        input_path (str): Directorio que contiene los archivos .xlsx.

    Returns:
        pd.DataFrame or None: Datos concatenados en mayúsculas y sin espacios
            en los extremos, o None si no se encuentran archivos.

    Notes:
        Lee la primera hoja de cada archivo con openpyxl. Omite archivos
        con errores de lectura, pero si todos fallan provoca IndexError.
        Los valores ausentes pueden convertirse en texto.
    """
    
    # --- LECTURA Y CONSOLIDACION DE ARCHIVOS ---
    # Buscar todos los archivos .xlsx en el directorio de entrada.
    all_files_xlsx = glob.glob(os.path.join(input_path, "*.xlsx"))

    if not all_files_xlsx:
        print(f"Advertencia: No se encontraron archivos .xlsx en '{input_path}'.")
        return

    # Leer cada archivo y agregarlo a una lista de DataFrames:
    lst_files_xlsx = []
    for filename in all_files_xlsx:
        try:
            print(f"Leyendo archivo: {os.path.basename(filename)}")
            # Usar pd.read_excel para archivos .xlsx, no pd.read_csv
            df = pd.read_excel(filename, dtype=str, engine='openpyxl')
            lst_files_xlsx.append(df)
        except PermissionError:
            print(f"  [ERROR] Permiso denegado para leer el archivo: {os.path.basename(filename)}."
                  "\n  Asegúrate de que no esté abierto en Excel y vuelve a intentarlo.")
        except Exception as e:
            print(f"  [ERROR] No se pudo procesar el archivo {os.path.basename(filename)}: {e}")

    # Concatenar todos los DataFrames en uno solo
    if len(lst_files_xlsx) == 0:
        df_consolidated = lst_files_xlsx[0]
    else:
         df_consolidated = pd.concat(lst_files_xlsx, axis=0, ignore_index=True)


    for col in df_consolidated.columns:
        df_consolidated[col] = df_consolidated[col].astype(str).str.upper().str.strip()
    
    return df_consolidated

# Asignacion pais
def asign_country_code(df_consolidated, df_country):
        """
        Asigna 'fk_Country' mediante una clave compuesta de país y destino.

        Args:
            df_consolidated (pd.DataFrame): Datos con 'Country Code'
                y 'Destination Country'.
            df_country (pd.DataFrame): Referencia con 'Country Code Concat'
                y 'Country'; las claves deben ser únicas.

        Returns:
            pd.DataFrame: El mismo objeto con 'code concat country'
                y 'fk_Country'. Sin coincidencia, el país queda ausente.

        Notes:
            Concatena los componentes sin separador y normaliza la clave.
            También normaliza todas las columnas de df_country directamente.
        """
        # Crear una columna 'code concat country' que concatena 'Country Code' y 'Destination Country'
        df_consolidated['code concat country'] = df_consolidated['Country Code'].astype(str) + df_consolidated['Destination Country'].astype(str)
        df_consolidated['code concat country'] = df_consolidated['code concat country'].str.upper().str.strip()

        # Crear un mapa de códigos de país a nombres de país
        for col in df_country.columns:
            df_country[col] = df_country[col].astype(str).str.upper().str.strip()
        country_map = df_country.set_index('Country Code Concat')['Country']

        # Usar .map() para crear la nueva columna 'new country'
        df_consolidated['fk_Country'] = df_consolidated['code concat country'].map(country_map)

        '''ESTA LINEA SE PUEDE ELIMINAR, ES PARA VER CUAL PAIS SE QUEDO SIN ASIGNACION
        
        '''
        #df_consolidated['pais']=df_consolidated['code concat country']+'-'+df_consolidated['fk_Country']
        
        #paises_unicos = df_consolidated['pais'].unique()
        #df_paises = pd.DataFrame(paises_unicos, columns=['code concat country-fk_Country'])
        #df_paises.to_excel(
        #    r'C:\Users\SSN0609\OneDrive - Stanley Black & Decker\Latin America - Regional Marketing - Marketing Analytics\Data\Processed-Dataflow\Shared_Information_for_Projects\Country\result-code concat country-fk_Country.xlsx', 
        #    index=False
        #)
        
      
        '''FIN DE LA LINEA'''
       
       
        return df_consolidated

def process_columns(df_consolidated,lst_columns):
    """    
        Renombra, calcula columnas clave ('fk_year_month', 'clasification', 'fk_date_country_customer_clasification',
        'fk_Date'), y selecciona el subconjunto final de columnas para el DataFrame procesado.
    Args:
        df_consolidated (pd.DataFrame): DataFrame consolidado que contiene todas las columnas sin procesar.
        lst_columns (list): Lista de strings con los nombres de las columnas finales deseadas, incluyendo las recién creadas (e.g., 'fk_Date', 'fk_Country').
    Returns:
        pd.DataFrame: DataFrame final, filtrado por lst_columns, listo para ser guardado.
    """
    try:
        

        # --- PROCESAMIENTO Y AGRUPACION ---
        # Crear una columna 'year_month' para usar en la agrupación (ej: '2023-01').
        # Se usa .str.zfill(2) para asegurar que los meses tengan dos dígitos (ej: '01', '02', etc.)
        # lo que mejora la consistencia y el orden de los nombres de archivo.   
        # 
        # Definir los mapeos que quieres aplicar
        mapeo_deseado = {
            'Sold-To-Customer Code': 'fk_Sold_To_Customer_Code',
            'Sold-To Customer Code': 'fk_Sold_To_Customer_Code', # La clave es diferente, el valor es el mismo
            'Country Material': 'fk_SKU',
            'Global Material': 'fk_SKU',
        }

        # Crear un nuevo diccionario de renombre que solo incluye las columnas existentes
        columnas_existentes = df_consolidated.columns
        mapeo_filtrado = {
            old_name: new_name
            for old_name, new_name in mapeo_deseado.items()
            if old_name in columnas_existentes
        }

        df_consolidated.rename(columns=mapeo_filtrado, inplace=True)    

        df_consolidated['fk_year_month'] = (df_consolidated['Fiscal Year'].astype(str) + '-' +
                                            df_consolidated['Fiscal Period'].astype(str).str.zfill(2))
        df_consolidated['clasification']=(df_consolidated['GPP Division'] + '-' +
                                         df_consolidated['GPP Category'] + '-' +
                                         df_consolidated['GPP Portfolio'])
        
        
       
        df_consolidated['fk_Date']=pd.to_datetime(df_consolidated['fk_year_month'],
                                                  format='%Y-%b',
                                                  errors='coerce')
       
        df_processed = df_consolidated[lst_columns].copy()                                                                                                                                                                           
        # Convertir todas las columnas a mayúsculas y eliminar espacios
        for col in df_processed.columns:        
            df_processed.loc[:,col] = df_consolidated[col].astype(str).str.upper().str.strip()    
       
    except KeyError as e:
                print(f"Error: La columna {e} no se encontró en los archivos. ")
    return df_processed







