from abc import ABC, abstractmethod

from .creature import Creature
from .flame import Flameling, Pyrodon
from .shapeshifters import Morphagon, Shiftling


class CreatureFactory(ABC):
    """Abstract factory: callers never need to know the concrete class."""

    @abstractmethod
    def create_base(self) -> Creature:
        """Create the base entity of the family."""

    @abstractmethod
    def create_evolved(self) -> Creature:
        """Create the evolved entity of the family."""


class FlameFactory(CreatureFactory):
    def create_base(self) -> Creature:
        return Flameling()

    def create_evolved(self) -> Creature:
        return Pyrodon()


class TransformCreatureFactory(CreatureFactory):
    def create_base(self) -> Creature:
        return Shiftling()

    def create_evolved(self) -> Creature:
        return Morphagon()
