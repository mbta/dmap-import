"""add inspection dataset

Revision ID: 12ba802858d5
Revises: 6008e1f3cbdd
Create Date: 2026-12-09 12:00:00.000000

"""

from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = "12ba802858d5"
down_revision: Union[str, None] = "6008e1f3cbdd"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "inspection",
        sa.Column("pk_id", sa.BigInteger(), nullable=False),
        sa.Column("dataset_id", sa.String(), nullable=True),
        sa.Column("id", sa.String(), nullable=True),
        sa.Column("inserted_dtm", sa.DateTime(), nullable=True),
        sa.Column("updated_dtm", sa.DateTime(), nullable=True),
        sa.Column("depersonalized_dtm", sa.DateTime(), nullable=True),
        sa.Column("updated_flag", sa.String(), nullable=True),
        sa.Column("holiday_flag", sa.String(), nullable=True),
        sa.Column("media_type_id", sa.String(), nullable=True),
        sa.Column("media_type_name", sa.String(), nullable=True),
        sa.Column("media_type_desc", sa.String(), nullable=True),
        sa.Column("media_class_id", sa.String(), nullable=True),
        sa.Column("media_class_name", sa.String(), nullable=True),
        sa.Column("media_class_desc", sa.String(), nullable=True),
        sa.Column("device_id", sa.String(), nullable=True),
        sa.Column("device_name", sa.String(), nullable=True),
        sa.Column("device_desc", sa.String(), nullable=True),
        sa.Column("device_status_id", sa.String(), nullable=True),
        sa.Column("facility_name", sa.String(), nullable=True),
        sa.Column("facility_desc", sa.String(), nullable=True),
        sa.Column("bus_desc", sa.String(), nullable=True),
        sa.Column("bus_status_id", sa.String(), nullable=True),
        sa.Column("bus_status_name", sa.String(), nullable=True),
        sa.Column("bus_status_desc", sa.String(), nullable=True),
        sa.Column("bus_type_id", sa.String(), nullable=True),
        sa.Column("bus_type_name", sa.String(), nullable=True),
        sa.Column("bus_type_desc", sa.String(), nullable=True),
        sa.Column("device_type_id", sa.String(), nullable=True),
        sa.Column("device_type_name", sa.String(), nullable=True),
        sa.Column("device_type_desc", sa.String(), nullable=True),
        sa.Column("transit_mode_id", sa.String(), nullable=True),
        sa.Column("transit_mode_name", sa.String(), nullable=True),
        sa.Column("transit_mode_desc", sa.String(), nullable=True),
        sa.Column("array_position", sa.String(), nullable=True),
        sa.Column("operator_id", sa.String(), nullable=True),
        sa.Column("operator_name", sa.String(), nullable=True),
        sa.Column("operator_desc", sa.String(), nullable=True),
        sa.Column("stop_point_id", sa.String(), nullable=True),
        sa.Column("stop_point_name", sa.String(), nullable=True),
        sa.Column("sector_name", sa.String(), nullable=True),
        sa.Column("sector_desc", sa.String(), nullable=True),
        sa.Column("stop_point_display_desc", sa.String(), nullable=True),
        sa.Column("active_flag", sa.String(), nullable=True),
        sa.Column("stop_point_type_id", sa.String(), nullable=True),
        sa.Column("stop_point_type_name", sa.String(), nullable=True),
        sa.Column("stop_point_type_desc", sa.String(), nullable=True),
        sa.Column("external_stop_point_id", sa.String(), nullable=True),
        sa.Column("line_route_id", sa.String(), nullable=True),
        sa.Column("route_number", sa.String(), nullable=True),
        sa.Column("route_type_id", sa.String(), nullable=True),
        sa.Column("route_type_name", sa.String(), nullable=True),
        sa.Column("route_type_desc", sa.String(), nullable=True),
        sa.Column("route_name", sa.String(), nullable=True),
        sa.Column("route_desc", sa.String(), nullable=True),
        sa.Column("external_route_id", sa.String(), nullable=True),
        sa.Column("expiry_dtm_last_updated", sa.String(), nullable=True),
        sa.Column("init_dtm", sa.DateTime(), nullable=True),
        sa.Column("issue_dtm", sa.DateTime(), nullable=True),
        sa.Column("issue_seq_nbr", sa.String(), nullable=True),
        sa.Column("rider_class_id", sa.String(), nullable=True),
        sa.Column("rider_class_name", sa.String(), nullable=True),
        sa.Column("rider_class_desc", sa.String(), nullable=True),
        sa.Column("overdrawn_dtm", sa.DateTime(), nullable=True),
        sa.Column("first_activation_dtm", sa.DateTime(), nullable=True),
        sa.Column("first_registration_dtm", sa.DateTime(), nullable=True),
        sa.Column("is_registered", sa.String(), nullable=True),
        sa.Column("first_load_dtm", sa.DateTime(), nullable=True),
        sa.Column("first_deposit_value", sa.String(), nullable=True),
        sa.Column("first_load_type", sa.String(), nullable=True),
        sa.Column("total_loads", sa.String(), nullable=True),
        sa.Column("total_pass_loads", sa.String(), nullable=True),
        sa.Column("total_deposit_value", sa.String(), nullable=True),
        sa.Column("total_active_passes", sa.String(), nullable=True),
        sa.Column("first_tap_dtm", sa.DateTime(), nullable=True),
        sa.Column("total_ride_count", sa.String(), nullable=True),
        sa.Column("total_tap_count", sa.String(), nullable=True),
        sa.Column("operating_day", sa.DateTime(), nullable=True),
        sa.Column("bus_id", sa.String(), nullable=True),
        sa.Column("facility_id", sa.String(), nullable=True),
        sa.Column("latitude", sa.Float(), nullable=True),
        sa.Column("longitude", sa.Float(), nullable=True),
        sa.Column("oa_account_id", sa.String(), nullable=True),
        sa.Column("serial_nbr", sa.String(), nullable=True),
        sa.Column("service_type_id", sa.String(), nullable=True),
        sa.Column("service_type_desc", sa.String(), nullable=True),
        sa.Column("service_type_name", sa.String(), nullable=True),
        sa.Column("transit_account_id", sa.String(), nullable=True),
        sa.Column("inspection_dtm", sa.DateTime(), nullable=True),
        sa.Column("inspection_id", sa.String(), nullable=True),
        sa.Column("sector_id", sa.String(), nullable=True),
        sa.Column("_exported_dtm", sa.DateTime(), nullable=True),
        sa.PrimaryKeyConstraint("pk_id"),
    )
    op.create_index(op.f("ix_inspection_dataset_id"), "inspection", ["dataset_id"], unique=False)


def downgrade() -> None:
    op.drop_index(op.f("ix_inspection_dataset_id"), table_name="inspection")
    op.drop_table("inspection")
