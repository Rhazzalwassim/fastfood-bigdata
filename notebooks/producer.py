"""Generateur FastFood.ma.

  --mode file  : ecrit N evenements dans un fichier JSON Lines (historique, Partie 2/3)
  --mode kafka : publie en continu dans le topic Kafka `orders` (Partie 4/5)
  --mode ref   : ecrit le referentiel restaurants.json (200 restaurants)

Simule ~5 % d'evenements en retard (jusqu'a 15 min) et ~2 % de doublons
(meme order_id + meme status).
"""
import argparse, json, random, time
from datetime import datetime, timedelta, timezone

random.seed(42)
CITIES = {
    "Casablanca": ("CAS", 33.5731, -7.5898),
    "Rabat":      ("RAB", 34.0209, -6.8416),
    "Marrakech":  ("MAR", 31.6295, -7.9811),
    "Tanger":     ("TNG", 35.7595, -5.8340),
}
CATEGORIES = ["pizza", "tacos", "sushi", "marocain", "burger", "poulet", "healthy", "patisserie"]
NAMES = ["Chez", "Le", "La Table de", "Snack", "Dar", "Food", "House of", "Le Petit"]
WORDS = ["Atlas", "Medina", "Oasis", "Riad", "Corniche", "Kasbah", "Palmier", "Soleil", "Argan", "Zellige"]


def build_restaurants(n=200):
    rng = random.Random(7)
    out = []
    for i in range(1, n + 1):
        city = rng.choice(list(CITIES))
        _, lat, lon = CITIES[city]
        out.append({
            "restaurant_id": f"R-{i:03d}",
            "name": f"{rng.choice(NAMES)} {rng.choice(WORDS)} {i}",
            "city": city,
            "category": rng.choice(CATEGORIES),
            "latitude": round(lat + rng.uniform(-0.06, 0.06), 6),
            "longitude": round(lon + rng.uniform(-0.06, 0.06), 6),
        })
    return out


RESTAURANTS = build_restaurants()


def iso(ts):
    return ts.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def order_lifecycle(order_num, base_time):
    """Retourne la liste des evenements d'une commande."""
    r = random.choice(RESTAURANTS)
    prefix = CITIES[r["city"]][0]
    common = {
        "order_id": f"ORD-{order_num:07d}",
        "restaurant_id": r["restaurant_id"],
        "customer_id": f"C-{random.randint(1, 20000):05d}",
        "city": r["city"],
        "amount_mad": round(random.uniform(35, 450), 2),
        "items_count": random.randint(1, 8),
        "distance_km": round(random.uniform(0.3, 12), 1),
        "courier_id": f"L-{prefix}-{random.randint(1, 40):02d}",
    }
    t = base_time
    events = [dict(common, status="CREATED", event_time=t)]
    if random.random() < 0.10:                      # ~10 % d'annulations
        t += timedelta(minutes=random.randint(1, 10))
        events.append(dict(common, status="CANCELLED", event_time=t))
    else:
        t += timedelta(minutes=random.randint(5, 20))
        events.append(dict(common, status="PICKED_UP", event_time=t))
        t += timedelta(minutes=random.randint(5, 30))
        events.append(dict(common, status="DELIVERED", event_time=t))
    return events


def degrade(evt):
    """Applique retard (5 %) et retourne 1 ou 2 copies (doublon 2 %)."""
    e = dict(evt)
    if random.random() < 0.05:                      # evenement en retard
        e["event_time"] = e["event_time"] - timedelta(minutes=random.uniform(1, 15))
    e["event_time"] = iso(e["event_time"])
    return [e, dict(e)] if random.random() < 0.02 else [e]


def gen_file(n, out):
    start = datetime(2026, 11, 15, 10, 0, tzinfo=timezone.utc)
    pending, written, order_num = [], 0, 0
    with open(out, "w") as f:
        while written < n:
            order_num += 1
            base = start + timedelta(seconds=order_num * 3)
            pending.extend(order_lifecycle(order_num, base))
            pending.sort(key=lambda e: e["event_time"])
            # emet les evenements dont l'heure est passee (ordre quasi-chronologique)
            while pending and pending[0]["event_time"] <= base and written < n:
                for e in degrade(pending.pop(0)):
                    if written < n:
                        f.write(json.dumps(e) + "\n"); written += 1
        for e in pending:                           # vide le reste
            for x in degrade(e):
                if written < n:
                    f.write(json.dumps(x) + "\n"); written += 1
    print(f"{written} evenements ecrits dans {out}")


def gen_kafka(rate, bootstrap, topic):
    from kafka import KafkaProducer                  # pip install kafka-python
    p = KafkaProducer(bootstrap_servers=bootstrap,
                      key_serializer=str.encode,
                      value_serializer=lambda v: json.dumps(v).encode())
    # Identifiants uniques a chaque lancement (sinon on rejoue les memes order_id)
    random.seed(time.time_ns())
    pending, order_num, sent = [], int(time.time()) % 9_000_000, 0
    print(f"Envoi vers {bootstrap}/{topic} a {rate} evt/s (Ctrl+C pour arreter)")
    try:
        while True:
            tick = time.time()
            now = datetime.now(timezone.utc)
            # une nouvelle commande ~ toutes les 3 evenements ; cycle de vie accelere (min -> s)
            while len([e for e in pending if e["event_time"] <= now]) < rate:
                order_num += 1
                evts = order_lifecycle(order_num, now)
                for i, e in enumerate(evts):        # etapes espacees de quelques secondes
                    e["event_time"] = now + timedelta(seconds=i * random.randint(5, 30))
                pending.extend(evts)
                if len(pending) > rate * 50:
                    break
            ready = sorted([e for e in pending if e["event_time"] <= now], key=lambda e: e["event_time"])[:rate]
            for e in ready:
                pending.remove(e)
                for x in degrade(e):
                    p.send(topic, key=x["order_id"], value=x); sent += 1
            p.flush()
            if sent and sent % (rate * 10) < rate:
                print(f"{sent} evenements envoyes")
            time.sleep(max(0, 1 - (time.time() - tick)))
    except KeyboardInterrupt:
        print(f"Arret : {sent} evenements envoyes")


def send_late(bootstrap, topic, minutes=15):
    """Envoie UN evenement avec event_time = maintenant - 15 min (test du watermark)."""
    from kafka import KafkaProducer
    p = KafkaProducer(bootstrap_servers=bootstrap, key_serializer=str.encode,
                      value_serializer=lambda v: json.dumps(v).encode())
    random.seed(time.time_ns())
    e = order_lifecycle(9999999, datetime.now(timezone.utc) - timedelta(minutes=minutes))[0]
    e["order_id"] = "ORD-LATE-15MIN"
    e["event_time"] = iso(e["event_time"])
    p.send(topic, key=e["order_id"], value=e); p.flush()
    print("Evenement en retard envoye :", json.dumps(e))


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["file", "kafka", "ref", "late"], required=True)
    ap.add_argument("--n", type=int, default=50000)
    ap.add_argument("--out", default="orders_history.jsonl")
    ap.add_argument("--rate", type=int, default=20)
    ap.add_argument("--bootstrap", default="kafka:9092")
    ap.add_argument("--topic", default="orders")
    a = ap.parse_args()
    if a.mode == "ref":
        out = a.out if a.out != "orders_history.jsonl" else "restaurants.json"
        with open(out, "w") as f:
            for r in RESTAURANTS:
                f.write(json.dumps(r, ensure_ascii=False) + "\n")
        print(f"{len(RESTAURANTS)} restaurants ecrits dans {out}")
    elif a.mode == "file":
        gen_file(a.n, a.out)
    elif a.mode == "late":
        send_late(a.bootstrap, a.topic)
    else:
        gen_kafka(a.rate, a.bootstrap, a.topic)
