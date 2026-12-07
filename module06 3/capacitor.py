from ex3 import TransformCreatureFactory
from ex3.capability import TransformCapability


def main() -> None:
    print("Testing Creature with transform capability")
    factory = TransformCreatureFactory()
    creatures = [
        ("base", factory.create_base()),
        ("evolved", factory.create_evolved()),
    ]
    for label, creature in creatures:
        print(f" {label}:")
        print(creature.describe())
        print(creature.attack())
        if not isinstance(creature, TransformCapability):
            print(f"{creature.name} has no transform capability")
            continue
        print(creature.transform())
        print(creature.attack())
        print(creature.revert())


if __name__ == "__main__":
    main()
