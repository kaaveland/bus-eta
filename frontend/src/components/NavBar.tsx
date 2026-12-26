import { NavLink } from "react-router-dom";
import { type TimeSlot } from "../UrlParams";

interface NavBarProps {
  slot: TimeSlot;
}

export default function NavBar({ slot }: NavBarProps) {
  const basePath = `/${slot.partition.year}/${slot.partition.month}/${slot.hour}`;

  return (
    <nav>
      <NavLink className="navigation" to={`${basePath}/comparison`}>
        Comparison
      </NavLink>
      <NavLink className="navigation" to={`${basePath}/hot-spots`}>
        Hot Spots
      </NavLink>
      <NavLink className="navigation" to={`${basePath}/legs`}>
        Leg Stats
      </NavLink>
      <NavLink className="navigation" to="/planner">
        Departure planner
      </NavLink>
      <NavLink className="navigation" to={`${basePath}/about`}>
        About
      </NavLink>
    </nav>
  );
}
