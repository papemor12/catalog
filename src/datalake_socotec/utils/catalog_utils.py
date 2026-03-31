import os 


env_catalog = {
    "dev": {
        "bronze": "bronze",
        "silver": "silver",
        "gold": "gold",
    },
    "rct": {
        "bronze": "bronze",
        "silver": "silver",
        "gold": "gold",
    },
    "prod": {
        "bronze": "`prod-bronze`",
        "silver": "`prod-silver`",
        "gold": "`prod-gold`",
    }
}
env = os.getenv("ENV", "dev")

def get_path(path: str):
    parts = path.split(".")
    if len(parts) > 3:
        raise ValueError(f"Wrong path format: {path}. Expected format: <catalog>.<schema>.<table>")

    catalog = parts[0]
    
    if catalog not in env_catalog[env].keys():
        raise ValueError(f"Unknown catalog: {catalog}. Expected one of: {env_catalog.keys()}")

    # Remplacer le layer par le vrai nom de catalog
    parts[0] = env_catalog[env][catalog]
    
    return ".".join(parts)
    
    