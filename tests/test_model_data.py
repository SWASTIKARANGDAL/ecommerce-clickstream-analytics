from ml.train_model import create_training_rows


def test_training_data_shape_and_label():
    rows = create_training_rows(25)
    assert len(rows) == 25
    assert all(len(row) == 5 for row in rows)
    assert {row[-1] for row in rows}.issubset({0.0, 1.0})
