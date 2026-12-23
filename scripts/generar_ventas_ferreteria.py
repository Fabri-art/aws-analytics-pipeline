"""Genera 55 000 ventas sintéticas de ferretería en CSV UTF-8."""

import csv
import random
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path


SEED = 404
N = 55_000
INICIO = date(2025, 11, 6)
FIN = date(2026, 11, 5)
DESTINO = Path(__file__).with_name("ventas_ferreteria.csv")

# producto, categoría, precio base, peso relativo de demanda
CATALOGO = [
    ("Cemento gris 50 kg", "Materiales", 9.80, 16),
    ("Varilla de fierro 12 mm", "Materiales", 12.50, 12),
    ("Ladrillo hueco", "Materiales", 0.75, 12),
    ("Arena fina 25 kg", "Materiales", 3.90, 9),
    ("Grava 25 kg", "Materiales", 4.20, 8),
    ("Pintura latex blanca 1 gal", "Pinturas", 22.90, 10),
    ("Pintura esmalte azul 1 gal", "Pinturas", 27.50, 5),
    ("Rodillo para pintura", "Pinturas", 6.80, 5),
    ("Brocha 3 pulgadas", "Pinturas", 4.60, 6),
    ("Taladro percutor 650 W", "Herramientas", 89.00, 4),
    ("Amoladora 4 pulgadas", "Herramientas", 72.00, 3),
    ("Martillo de una", "Herramientas", 14.80, 5),
    ("Juego de destornilladores", "Herramientas", 18.90, 4),
    ("Tubo PVC 1/2 pulgada", "Plomeria", 5.40, 9),
    ("Codo PVC 1/2 pulgada", "Plomeria", 1.20, 8),
    ("Llave de paso 1/2 pulgada", "Plomeria", 11.90, 5),
    ("Clavos 2 pulgadas 1 kg", "Fijaciones", 5.10, 10),
    ("Tornillos 1 pulgada caja", "Fijaciones", 7.60, 8),
    ("Silicona selladora", "Adhesivos", 8.70, 6),
    ("Pegamento para PVC", "Adhesivos", 6.20, 5),
    ("Cable electrico 10 m", "Electricidad", 19.50, 6),
    ("Tomacorriente doble", "Electricidad", 6.90, 5),
]


def main():
    rng = random.Random(SEED)
    dias = [INICIO + timedelta(days=i) for i in range((FIN - INICIO).days + 1)]
    # La actividad aumenta ligeramente los sábados y en diciembre.
    pesos_dias = [
        (1.16 if d.weekday() == 5 else 0.72 if d.weekday() == 6 else 1.0)
        * (1.25 if d.month == 12 else 1.0)
        for d in dias
    ]
    pesos_productos = [p[3] for p in CATALOGO]
    with DESTINO.open("w", newline="", encoding="utf-8") as archivo:
        escritor = csv.writer(archivo)
        escritor.writerow(["id_venta", "fecha", "producto", "categoria", "cantidad", "precio_unitario", "total_venta"])
        for i in range(1, N + 1):
            fecha = rng.choices(dias, weights=pesos_dias, k=1)[0]
            # Incluye todo el catálogo, incluso con una semilla diferente.
            producto, categoria, base, _ = CATALOGO[i - 1] if i <= len(CATALOGO) else rng.choices(CATALOGO, weights=pesos_productos, k=1)[0]
            cantidad = rng.randint(1, 2 if categoria == "Herramientas" else 6 if categoria == "Materiales" else 4)
            factor = rng.uniform(0.92, 1.08)
            precio = Decimal(str(base * factor)).quantize(Decimal("0.01"))
            total = precio * cantidad
            escritor.writerow([i, fecha.isoformat(), producto, categoria, cantidad, f"{precio:.2f}", f"{total:.2f}"])
    print(f"Generado: {DESTINO} ({N} registros, {INICIO} a {FIN})")


if __name__ == "__main__":
    main()
