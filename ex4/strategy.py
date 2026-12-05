from abc import ABC, abstractmethod

from ex3.capability import TransformCapability
from ex3.creature import Creature


class InvalidStrategyError(Exception):
    """Raised when a strategy is applied to an unsuitable entity."""


class BattleStrategy(ABC):
    """How an entity fights; the tournament only calls act()."""

    name: str = "Abstract"

    @abstractmethod
    def is_valid(self, creature: Creature) -> bool:
        """Tell whether the entity is suitable for this strategy."""

    @abstractmethod
    def act(self, creature: Creature) -> None:
        """Make the entity fight according to this strategy."""


class NormalStrategy(BattleStrategy):
    name = "Normal"

    def is_valid(self, creature: Creature) -> bool:
        return isinstance(creature, Creature)

    def act(self, creature: Creature) -> None:
        if not self.is_valid(creature):
            raise InvalidStrategyError(
                f"Invalid entity '{type(creature).__name__}' for this normal "
                "strategy"
            )
        print(creature.attack())


class AggressiveStrategy(BattleStrategy):
    name = "Aggressive"

    def is_valid(self, creature: Creature) -> bool:
        return isinstance(creature, TransformCapability)

    def act(self, creature: Creature) -> None:
        if not isinstance(creature, TransformCapability):
            raise InvalidStrategyError(
                f"Invalid Creature '{creature.name}' "
                "for this aggressive strategy"
            )
        print(creature.transform())
        print(creature.attack())
        print(creature.revert())
