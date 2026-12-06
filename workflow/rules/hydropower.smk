"""Rules for hydropower specifics.

Dams are kept in a separate file because a GeoDataFrame holds a single geometry per row.
Each dam is linked to the powerplant it supplies through `powerplant_id`.
"""


rule hydropower_dams:
    input:
        dams=rules.prepare_hydropower.output.dams_path,
        powerplants=workflow.pathvars.apply("<powerplants>").format(
            shapes="{shapes}",
            adjustment="unadjusted",
            category="hydropower",
        ),
    output:
        dams="<dams>",
    log:
        "<logs>/{shapes}/hydropower_dams.log",
    conda:
        "../envs/module.yaml"
    message:
        "Selecting the dams of the hydropower powerplants in {wildcards.shapes}."
    script:
        "../scripts/hydropower_dams.py"
