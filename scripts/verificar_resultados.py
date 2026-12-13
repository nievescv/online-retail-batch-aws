#!/usr/bin/env python3
"""Verifica los CSV de resultados exportados de Athena.

Recalcula los totales que se documentan en el README y falla si alguno
no cuadra. No necesita dependencias externas: solo la biblioteca estándar.

Uso:
    python scripts/verificar_resultados.py
"""

from __future__ import annotations

import csv
import sys
from pathlib import Path

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")

RAIZ = Path(__file__).resolve().parent.parent
RESULTADOS = RAIZ / "data" / "resultados"
TOLERANCIA = 0.01

ESPERADO = {
    "filas": 10,
    "pedidos": 52_610,
    "unidades": 10_340_028,
    "ingresos": 18_963_752.72,
    "reino_unido": 16_541_260.04,
    "cuota_reino_unido": 87.2,
    "producto": ("22423", 327_813.65),
    "cliente": ("18102", 598_215.22),
}


def leer(nombre: str) -> list[dict[str, str]]:
    ruta = RESULTADOS / nombre
    if not ruta.exists():
        raise SystemExit(f"No existe {ruta}")
    with ruta.open(encoding="utf-8", newline="") as fichero:
        return list(csv.DictReader(fichero))


def main() -> int:
    paises = leer("ingresos_pais.csv")
    productos = leer("top_productos.csv")
    clientes = leer("top_clientes.csv")

    ingresos = sum(float(p["ingresos_totales"]) for p in paises)
    pedidos = sum(int(p["total_pedidos"]) for p in paises)
    unidades = sum(int(p["unidades_vendidas"]) for p in paises)
    reino_unido = next(
        float(p["ingresos_totales"]) for p in paises if p["country"] == "United Kingdom"
    )
    cuota = reino_unido / ingresos * 100

    producto = max(productos, key=lambda p: float(p["ingresos_generados"]))
    cliente = max(clientes, key=lambda c: float(c["valor_total_cliente"]))

    comprobaciones = [
        ("10 países en el top", len(paises) == ESPERADO["filas"], len(paises)),
        ("10 productos en el top", len(productos) == ESPERADO["filas"], len(productos)),
        ("10 clientes en el top", len(clientes) == ESPERADO["filas"], len(clientes)),
        ("pedidos únicos", pedidos == ESPERADO["pedidos"], pedidos),
        ("unidades vendidas", unidades == ESPERADO["unidades"], unidades),
        (
            "ingresos del top 10",
            abs(ingresos - ESPERADO["ingresos"]) < TOLERANCIA,
            round(ingresos, 2),
        ),
        (
            "ingresos de Reino Unido",
            abs(reino_unido - ESPERADO["reino_unido"]) < TOLERANCIA,
            round(reino_unido, 2),
        ),
        (
            "cuota de Reino Unido",
            abs(cuota - ESPERADO["cuota_reino_unido"]) < 0.1,
            round(cuota, 1),
        ),
        (
            "producto líder",
            producto["stockcode"] == ESPERADO["producto"][0]
            and abs(float(producto["ingresos_generados"]) - ESPERADO["producto"][1])
            < TOLERANCIA,
            producto["stockcode"],
        ),
        (
            "cliente líder",
            cliente["customer_id"] == ESPERADO["cliente"][0]
            and abs(float(cliente["valor_total_cliente"]) - ESPERADO["cliente"][1])
            < TOLERANCIA,
            cliente["customer_id"],
        ),
    ]

    print("Verificación de los resultados de Athena")
    print("=" * 54)
    fallos = 0
    for nombre, correcto, valor in comprobaciones:
        print(f"[{'OK ' if correcto else 'ERROR'}] {nombre:<30} {valor}")
        fallos += not correcto
    print("=" * 54)
    print(f"{len(comprobaciones) - fallos}/{len(comprobaciones)} comprobaciones correctas")
    return 1 if fallos else 0


if __name__ == "__main__":
    raise SystemExit(main())
