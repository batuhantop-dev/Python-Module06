from ex3 import CreatureFactory, FlameFactory, TransformCreatureFactory
from ex4 import (
    AggressiveStrategy,
    BattleStrategy,
    InvalidStrategyError,
    NormalStrategy,
)


def describe_opponents(
    opponents: list[tuple[CreatureFactory, BattleStrategy]]
) -> str:
    labels = [
        f"({factory.create_base().name}+{strategy.name})"
        for factory, strategy in opponents
    ]
    return "[ " + ", ".join(labels) + " ]"


def battle(opponents: list[tuple[CreatureFactory, BattleStrategy]]) -> None:
    print("*** Tournament ***")
    print(f"{len(opponents)} opponents involved")
    fighters = [
        (factory.create_base(), strategy) for factory, strategy in opponents
    ]
    try:
        for i in range(len(fighters)):
            for j in range(i + 1, len(fighters)):
                creature_a, strategy_a = fighters[i]
                creature_b, strategy_b = fighters[j]
                print("\n* Battle *")
                print(creature_a.describe())
                print(" vs.")
                print(creature_b.describe())
                print(" now fight!")
                strategy_a.act(creature_a)
                strategy_b.act(creature_b)
    except InvalidStrategyError as error:
        print(f"Battle error, aborting tournament: {error}")


def main() -> None:
    flame = FlameFactory()
    transform = TransformCreatureFactory()
    normal = NormalStrategy()
    aggressive = AggressiveStrategy()

    tournaments: list[
        tuple[str, list[tuple[CreatureFactory, BattleStrategy]]]
    ] = [
        ("basic", [(flame, normal), (transform, aggressive)]),
        ("error", [(transform, aggressive), (flame, aggressive)]),
        ("multiple", [(flame, normal), (transform, aggressive),
                      (transform, normal)]),
    ]
    for index, (label, opponents) in enumerate(tournaments):
        if index > 0:
            print()
        print(f"Tournament {index} ({label})")
        print(f" {describe_opponents(opponents)}")
        battle(opponents)


if __name__ == "__main__":
    main()
