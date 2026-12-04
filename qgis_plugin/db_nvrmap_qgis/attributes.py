"""Attribute logic shared by every output format.

This is a dependency free re-implementation of the row/zone/site logic in
``db_nvrmap.core`` so it can run inside QGIS's Python without geopandas.

Input rows are plain dicts with the keys returned by :mod:`db_nvrmap_qgis.db`:
``view_pfi``, ``bioregcode``, ``evc`` and ``area_ha``.
"""

from datetime import date

from .schemas import ENSYM_2013, NVRMAP, SCHEMAS

DEFAULT_BCS = "LC"


def canonical_pfi(value):
    """Normalise a PFI value to the string form used for site mapping.

    Accepts ints, floats that hold a whole number (``378176.0``) and strings.
    Strings are kept as-is apart from surrounding whitespace, so PFIs with
    leading zeros survive. Raises ``ValueError`` for empty or fractional values.
    """
    if value is None:
        raise ValueError("PFI value is empty")
    if isinstance(value, bool):
        raise ValueError(f"PFI value {value!r} is not a number")
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        if not value.is_integer():
            raise ValueError(f"PFI value {value!r} is not a whole number")
        return str(int(value))

    text = str(value).strip()
    if not text:
        raise ValueError("PFI value is empty")
    if "." in text or "e" in text.lower():
        try:
            number = float(text)
        except ValueError:
            return text
        if number.is_integer():
            return str(int(number))
    return text


def generate_zone_id(count, site_index):
    """Turn the running zone count for a site into a zone ID.

    Zones run A-Z, then AA, BB, ... Exactly the same arithmetic as
    ``db_nvrmap.core.generate_zone_id`` (including its behaviour past ZZ).
    """
    if count[site_index - 1] <= 26:
        return chr(ord("@") + count[site_index - 1])
    return chr(ord("@") + count[site_index - 1] - 26) * 2


def _evc_code(evc):
    """Zero pad an EVC code to four digits, as the CLI does."""
    try:
        return str(int(evc)).zfill(4)
    except (TypeError, ValueError):
        return str(evc).zfill(4)


def format_bioevc_nvrmap(bioregcode, evc):
    """Build the NVRMap ``veg_codes`` value (bioregion + EVC)."""
    code = str(bioregcode)
    evc_code = _evc_code(evc)
    if len(code) <= 3:
        return f"{code}_{evc_code}"
    return f"{code}{evc_code}"


def format_bioevc_ensym(bioregcode, evc):
    """Build the EnSym ``HH_EVC`` value (bioregion + EVC)."""
    code = str(bioregcode)
    evc_code = _evc_code(evc)
    if len(code) <= 3:
        return f"{code}_{evc_code}"
    if len(code) == 4:
        return f"{code}{evc_code}"
    return ""


def normalise_bcs(value):
    """Reduce a raw BCS cell to the single value written to the shapefile."""
    if not isinstance(value, str) or not value or value == "TBC":
        return DEFAULT_BCS
    if value != DEFAULT_BCS:
        return value[0]
    return DEFAULT_BCS


def site_index_map(view_pfis):
    """Map each view PFI to its 1-based site index.

    With a single site every row is site 1, which matches the CLI.
    """
    if len(view_pfis) > 1:
        return {pfi: index + 1 for index, pfi in enumerate(view_pfis)}
    return {}


def build_records(
    rows,
    view_pfis,
    output_format,
    project,
    collector,
    gain_score,
    habitat_score,
    bcs_lookup=None,
    survey_date=None,
):
    """Build the output attribute records for ``rows``.

    Args:
        rows: iterable of dicts with ``view_pfi``, ``bioregcode``, ``evc`` and
            ``area_ha``.
        view_pfis: site keys, in the order they should be numbered.
        output_format: one of the keys of :data:`db_nvrmap_qgis.schemas.SCHEMAS`.
        project: value for ``prop_id`` / ``HH_PAI``.
        collector: value for ``cp`` / ``HH_CP``.
        gain_score: value for ``gain_score`` / ``G_S`` / ``G_HA``.
        habitat_score: value for ``cond_score`` / ``HH_H_S``.
        bcs_lookup: callable taking a bioevc code and returning a BCS value.
            Only used for EnSym 2017 output.
        survey_date: :class:`datetime.date` to stamp the rows with, defaults to
            today.

    Returns:
        A list of dicts, one per row, with keys in schema order.
    """
    if output_format not in SCHEMAS:
        raise ValueError(f"Unknown output format: {output_format!r}")
    if survey_date is None:
        survey_date = date.today()

    keys = [canonical_pfi(pfi) for pfi in view_pfis]
    counts = [0] * max(len(keys), 1)
    pfi_to_site = site_index_map(keys)

    records = []
    for row in rows:
        site = pfi_to_site.get(canonical_pfi(row["view_pfi"]), 1)
        counts[site - 1] += 1
        zone_id = generate_zone_id(counts, site)

        if output_format == NVRMAP:
            values = {
                "site_id": site,
                "zone_id": zone_id,
                "prop_id": project,
                "vlot": 0,
                "lot": 0,
                "recruits": 0,
                "type": "p",
                "cp": collector,
                "veg_codes": format_bioevc_nvrmap(row["bioregcode"], row["evc"]),
                "lt_count": 0,
                "cond_score": habitat_score,
                "gain_score": gain_score,
                "surv_date": int(survey_date.strftime("%Y%m%d")),
            }
        else:
            bioevc = format_bioevc_ensym(row["bioregcode"], row["evc"])
            bcs = bcs_lookup(bioevc) if bcs_lookup is not None else DEFAULT_BCS
            values = {
                "HH_PAI": project,
                "HH_D": survey_date,
                "HH_CP": collector,
                "HH_SI": site,
                "HH_ZI": zone_id,
                "HH_VAC": "P",
                "HH_EVC": bioevc,
                "BCS": bcs,
                "LT_CNT": 0,
                "HH_H_S": habitat_score,
                "G_S": gain_score,
                "HH_A": row["area_ha"],
            }
            if output_format == ENSYM_2013:
                # EnSym 2013 SBEU drops the EVC/BCS/large tree fields and
                # reports gain per hectare instead of a gain score.
                for name in ("HH_EVC", "BCS", "LT_CNT"):
                    del values[name]
                values["G_HA"] = values.pop("G_S")

        records.append({name: values[name] for name in SCHEMAS[output_format]})

    return records
