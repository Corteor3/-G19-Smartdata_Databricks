resources:
  jobs:
    Jb_Oq_Clientes:
      name: Jb_Oq_Clientes
      description: "Job  orquestador para el programa clientes que ejecuta la
        ETL  desde la capa Bronce hasta Oro "
      email_notifications:
        on_failure:
          - jdcortiz3@gmail.com
        on_duration_warning_threshold_exceeded:
          - jdcortiz3@gmail.com
      timeout_seconds: 900
      health:
        rules:
          - metric: RUN_DURATION_SECONDS
            op: GREATER_THAN
            value: 600
      trigger:
        pause_status: UNPAUSED
        periodic:
          interval: 2
          unit: MINUTES
      tasks:
        - task_key: Nb_Bronce
          notebook_task:
            notebook_path: /Workspace/Users/jdcortiz3@gmail.com/-G19-Smartdata_Databricks/ProductosDeDatos/Clientes  -
              Clase 5/resources/notebook/1.Nb_Bronce_Clientes
            base_parameters:
              scheme: plata
            source: WORKSPACE
        - task_key: Nb_plata
          depends_on:
            - task_key: Nb_Bronce
          notebook_task:
            notebook_path: /Workspace/Users/jdcortiz3@gmail.com/-G19-Smartdata_Databricks/ProductosDeDatos/Clientes  -
              Clase 5/resources/notebook/2.Nb_Plata_Clientes
            source: WORKSPACE
        - task_key: Nb__Oro
          depends_on:
            - task_key: Nb_plata
          notebook_task:
            notebook_path: /Workspace/Users/jdcortiz3@gmail.com/-G19-Smartdata_Databricks/ProductosDeDatos/Clientes  -
              Clase 5/resources/notebook/3.Nb_Oro_Clientes
            source: WORKSPACE
      tags:
        AreaResponsable: AreaingenieriaDatos
      queue:
        enabled: true
      parameters:
        - name: Catalogo
          default: Clientes
        - name: Tipo_Cliente
          default: España
        - name: FlagSimulacion
          default: "true"
      environments:
        - environment_key: Default
          spec:
            environment_version: "6"
      performance_target: PERFORMANCE_OPTIMIZED
