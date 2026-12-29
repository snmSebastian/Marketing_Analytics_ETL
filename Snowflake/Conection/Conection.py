"""
---------------------------------------------------
Conecta con Snowflake mediante navegador externo o credenciales configuradas
y ejecuta SQL para obtener resultados como DataFrames de pandas.

Las funciones reciben la base de datos y el esquema, o una conexión y SQL.
Imprimen mensajes de estado o error y devuelven None ante errores capturados.
No cierran conexiones ni cursores.

NOTA:
¡Mucho cuidado! Este módulo es una LIBRERÍA CORE. Prácticamente todos los scripts 
de extracción (`QuerySales`, `QueryDemand`, `QueryNameSku`) dependen de este archivo. 
Si cambias algo en `conn_params` (como el warehouse o el rol), podrías romper el 
acceso de todo el equipo de LAG. 
Ojo: Como usa `externalbrowser`, siempre va a pedirte interacción humana. No sirve 
para procesos 100% automáticos en servidores "ciegos" sin antes cambiar el método a 
Service Account.
"""

#--------------------------------------------------
#---------------- LIBRERIAS -----------------------
#--------------------------------------------------
import snowflake.connector

def conectar_snowflake_sso(Database:str, Schema:str):
    """
    Establece una conexión con Snowflake utilizando el navegador 
    para autenticación (SSO / External Browser).

    Args:
        Database (str): Nombre de la base de datos a conectar.
        Schema (str): Nombre del esquema específico dentro de la base de datos.

    Returns:
        snowflake.connector.connection: Objeto de conexión si es exitoso, None en caso contrario.
    """

    # --- CONFIGURACIÓN DE PARÁMETROS DE CONEXIÓN --
    conn_params = {
        "account": "PAA12529-SBD_CASPIAN",
        "user": "SEBASTIAN.NUNEZ@SBDINC.COM",
        "authenticator": "externalbrowser",
        "role": "SSN0609_ROLE",
        "warehouse": "DEV_AIDA_WH",
        "database": Database,
        "schema": Schema
    }

    try:
        # Establecer la conexión
        print(">>> Iniciando autenticación... Por favor, revisa tu navegador.")
        ctx = snowflake.connector.connect(**conn_params)
        
        print(">>> Conexión exitosa.")
        return ctx

    except Exception as e:
        print(f">>> Error al conectar: {e}")
        return None


def conectar_snowflake_password(Database:str, Schema:str):
    """
    Establece una conexión con Snowflake utilizando usuario y contraseña directa.

    Args:
        Database (str): Nombre de la base de datos.
        Schema (str): Nombre del esquema.
        Password (str): Tu contraseña de Snowflake.

    Returns:
        snowflake.connector.connection: Objeto de conexión.
    """

    # --- CONFIGURACIÓN DE PARÁMETROS DE CONEXIÓN --
    conn_params = {
        "account": "PAA12529-SBD_CASPIAN", # Identificador de la cuenta extraído del servidor
        "user": "SVC-PowerBI-BrazilBI",       # El usuario de la cuenta de servicio
        "password": r"{4yaeH-s5u.OTbzk'I1)",   # Contraseña provista
        "role": "SVC_POWERBI_BRAZILBI_RW",    # Nuevo rol asignado
        "warehouse": "PROD_PBI_WH",           # Nuevo warehouse de producción
        "database": Database,
        "schema": Schema
    }


    try:
        # Establecer la conexión
        print("Conectando a Snowflake...")
        ctx = snowflake.connector.connect(**conn_params)
        if ctx is None:
            print("🛑 Proceso detenido: Error en la conexión a Snowflake.")
            return
        print("Conexión exitosa(via password).")
        return ctx
    except snowflake.connector.errors.ProgrammingError as e:
        print(f"❌ Error de credenciales o permisos: {e}")
        return None
    except Exception as e:
        print(f"Error al conectar: {e}")
        return None
    

def query(conexion,sql:str):
    """
    Ejecuta una consulta SQL en la conexión proporcionada y retorna los resultados.

    Args:
        conexion: Objeto de conexión activo de Snowflake.
        sql (str): Cadena de texto con la consulta SQL a ejecutar.

    Returns:
        pd.DataFrame: Resultados de la consulta en un DataFrame de Pandas.
    """
    try: 
        # --- EJECUCIÓN DE CONSULTA ---
        cs = conexion.cursor()
        result=cs.execute(sql).fetch_pandas_all()
        return result
    except Exception as e:
        print(f">>> Error al ejecutar la consulta: {e}")
        return None
    finally:
            if conexion is not None:
                try:
                    conexion.close()
                except Exception as e:
                    print(f">>> Error al cerrar la conexión: {e}")
